/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.impala.util.paimon;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;

import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.impala.analysis.LiteralExpr;
import org.apache.impala.analysis.NullLiteral;
import org.apache.impala.catalog.CatalogObject.ThriftObjectType;
import org.apache.impala.catalog.FeCatalogUtils;
import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.FileDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.HdfsPartition;
import org.apache.impala.catalog.HdfsStorageDescriptor;
import org.apache.impala.catalog.HdfsTable;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.thrift.TColumnValue;
import org.apache.impala.thrift.THdfsFileFormat;
import org.apache.impala.thrift.THdfsPartition;
import org.apache.impala.thrift.THdfsTable;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.util.ListMap;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Helpers for Layer 2 append-only Parquet Paimon scans that reuse
 * {@code HdfsParquetScanner}. Builds FileDescriptors / HdfsPartitions from planned
 * DataSplits and stashes plan-time partitions for descriptor thrift serialization.
 */
public final class PaimonHdfsScanSupport {
  private static final Logger LOG = LoggerFactory.getLogger(PaimonHdfsScanSupport.class);

  /**
   * Plan-time partitions keyed by table full name. Used when serializing
   * {@code THdfsTable} so BE receives partition key values without mutating the
   * catalog-cached embedded {@link HdfsTable}.
   */
  private static final ThreadLocal<Map<String, List<HdfsPartition>>> PLANNED_PARTITIONS =
      ThreadLocal.withInitial(Maps::newHashMap);

  private PaimonHdfsScanSupport() {}

  /**
   * Registers plan-time partitions for {@code tableFullName}. Multiple Layer 2 scans of
   * the same table (e.g. Q54's repeated {@code date_dim} scans) each allocate distinct
   * partition ids, so entries are merged by id rather than replaced.
   */
  public static void setPlannedPartitions(String tableFullName, List<HdfsPartition> parts) {
    Preconditions.checkNotNull(tableFullName);
    Preconditions.checkNotNull(parts);
    Map<String, List<HdfsPartition>> map = PLANNED_PARTITIONS.get();
    List<HdfsPartition> existing = map.get(tableFullName);
    if (existing == null) {
      map.put(tableFullName, Lists.newArrayList(parts));
      return;
    }
    // Merge by id so later scans of the same table keep earlier partition descriptors.
    Set<Long> seen = new HashSet<>();
    for (HdfsPartition p : existing) seen.add(p.getId());
    for (HdfsPartition p : parts) {
      if (seen.add(p.getId())) existing.add(p);
    }
  }

  public static List<HdfsPartition> getPlannedPartitions(String tableFullName) {
    return PLANNED_PARTITIONS.get().get(tableFullName);
  }

  public static void clearPlannedPartitions() {
    PLANNED_PARTITIONS.remove();
  }

  /** Rewrite the HMS storage descriptor so the embedded HdfsTable is Parquet. */
  public static void forceParquetStorageDescriptor(StorageDescriptor sd) {
    Preconditions.checkNotNull(sd);
    sd.setInputFormat(HdfsFileFormat.PARQUET.inputFormat());
    sd.setOutputFormat(HdfsFileFormat.PARQUET.outputFormat());
    org.apache.hadoop.hive.metastore.api.SerDeInfo serde = sd.getSerdeInfo();
    if (serde == null) {
      serde = new org.apache.hadoop.hive.metastore.api.SerDeInfo();
      serde.setParameters(Maps.newHashMap());
      sd.setSerdeInfo(serde);
    } else if (serde.getParameters() == null) {
      serde.setParameters(Maps.newHashMap());
    }
    serde.setSerializationLib(
        "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe");
  }

  /**
   * Explode {@code splits} into one {@link HdfsPartition} per distinct partition-key
   * combination (or a single unpartitioned partition). Each partition holds the
   * FileDescriptors for its data files.
   */
  public static List<HdfsPartition> buildPartitionsFromSplits(FePaimonTable table,
      HdfsTable hdfsTable, List<Split> splits) throws IOException {
    Preconditions.checkNotNull(table);
    Preconditions.checkNotNull(hdfsTable);
    Preconditions.checkNotNull(splits);

    Table apiTable = table.getPaimonApiTable();
    Preconditions.checkState(apiTable instanceof DataTable,
        "Layer 2 HDFS scan requires a DataTable");
    ListMap<TNetworkAddress> hostIndex = hdfsTable.getHostIndex();
    Path tableLoc = new Path(((DataTable) apiTable).location().toString());

    // Preserve insertion order for stable explain / scheduling.
    Map<String, PartitionAccum> byPart = new LinkedHashMap<>();
    for (Split split : splits) {
      if (!(split instanceof DataSplit)) continue;
      DataSplit dataSplit = (DataSplit) split;
      List<TColumnValue> partVals = PaimonSplitMetadata.partitionValues(apiTable, split);
      String partKey = partitionKey(partVals);
      PartitionAccum accum = byPart.computeIfAbsent(partKey,
          k -> new PartitionAccum(partVals));
      List<DataFileMeta> files = dataSplit.dataFiles();
      if (files == null) continue;
      for (DataFileMeta meta : files) {
        if (meta == null) continue;
        String absPath = fileAbsolutePath(dataSplit, meta);
        FileDescriptor fd = createFileDescriptor(absPath, meta, tableLoc, hostIndex);
        accum.files.add(fd);
        if (meta.rowCount() > 0) accum.numRows += meta.rowCount();
      }
    }

    HdfsStorageDescriptor storageDesc = parquetStorageDescriptor(hdfsTable.getName());
    List<HdfsPartition> result = Lists.newArrayListWithCapacity(byPart.size());
    // Keep partition location at the table root. FileDescriptors store paths relative to
    // tableLoc (bucketPath already includes Paimon partition directories); nesting
    // makePartName into location would double the partition prefix on open.
    String location = tableLoc.toString();
    for (PartitionAccum accum : byPart.values()) {
      List<LiteralExpr> keyExprs = toPartitionLiterals(table, accum.partVals);
      HdfsPartition.Builder builder = new HdfsPartition.Builder(hdfsTable)
          .setPartitionKeyValues(keyExprs)
          .setFileDescriptors(accum.files)
          .setLocation(location)
          .setFileFormatDescriptor(storageDesc)
          .setNumRows(accum.numRows > 0 ? accum.numRows : -1);
      result.add(builder.build());
    }
    if (result.isEmpty()) {
      // No files: still emit one empty partition so the scan node can open.
      HdfsPartition.Builder builder = new HdfsPartition.Builder(hdfsTable)
          .setPartitionKeyValues(Collections.emptyList())
          .setFileDescriptors(Collections.emptyList())
          .setLocation(tableLoc.toString())
          .setFileFormatDescriptor(storageDesc);
      result.add(builder.build());
    }
    return result;
  }

  /**
   * Build a {@link THdfsTable} for the descriptor table. Prefers plan-time partitions
   * when present so partition key values reach the backend.
   */
  public static THdfsTable toTHdfsTable(FePaimonTable table, HdfsTable hdfsTable,
      Set<Long> referencedPartitions) {
    Preconditions.checkNotNull(hdfsTable);
    List<HdfsPartition> planned = getPlannedPartitions(table.getFullName());
    if (planned == null || planned.isEmpty()) {
      THdfsTable tHdfs = hdfsTable.getTHdfsTable(
          ThriftObjectType.DESCRIPTOR_ONLY, referencedPartitions);
      if (tHdfs.getPrototype_partition() != null) {
        forceParquetOnTPartition(tHdfs.getPrototype_partition());
      }
      if (tHdfs.getPartitions() != null) {
        for (THdfsPartition p : tHdfs.getPartitions().values()) {
          forceParquetOnTPartition(p);
        }
      }
      return tHdfs;
    }
    Map<Long, THdfsPartition> idToPartition = Maps.newHashMap();
    for (HdfsPartition part : planned) {
      if (referencedPartitions != null && !referencedPartitions.contains(part.getId())) {
        continue;
      }
      idToPartition.put(part.getId(),
          FeCatalogUtils.fsPartitionToThrift(part, ThriftObjectType.DESCRIPTOR_ONLY));
    }
    // Prototype: reuse an empty DESCRIPTOR_ONLY table and take its prototype.
    THdfsTable skeleton = hdfsTable.getTHdfsTable(
        ThriftObjectType.DESCRIPTOR_ONLY, Collections.emptySet());
    THdfsPartition prototype = skeleton.getPrototype_partition();
    forceParquetOnTPartition(prototype);
    for (THdfsPartition p : idToPartition.values()) forceParquetOnTPartition(p);

    THdfsTable tHdfs = new THdfsTable(hdfsTable.getHdfsBaseDir(),
        table.getColumnNames(), hdfsTable.getNullPartitionKeyValue(),
        FeFsTable.DEFAULT_NULL_COLUMN_VALUE, idToPartition, prototype);
    tHdfs.setNetwork_addresses(hdfsTable.getHostIndex().getList());
    tHdfs.setPartition_prefixes(
        hdfsTable.getPartitionLocationCompressor().getPrefixes());
    return tHdfs;
  }

  private static void forceParquetOnTPartition(THdfsPartition part) {
    if (part == null || part.getHdfs_storage_descriptor() == null) return;
    part.getHdfs_storage_descriptor().setFileFormat(THdfsFileFormat.PARQUET);
  }

  private static HdfsStorageDescriptor parquetStorageDescriptor(String tblName)
      throws IOException {
    StorageDescriptor sd = new StorageDescriptor();
    forceParquetStorageDescriptor(sd);
    sd.setLocation("");
    try {
      return HdfsStorageDescriptor.fromStorageDescriptor(tblName, sd);
    } catch (HdfsStorageDescriptor.InvalidStorageDescriptorException e) {
      throw new IOException("Failed to build Parquet storage descriptor for " + tblName, e);
    }
  }

  private static FileDescriptor createFileDescriptor(String absPath, DataFileMeta meta,
      Path tableLoc, ListMap<TNetworkAddress> hostIndex) throws IOException {
    Path filePath = FileSystemUtil.createFullyQualifiedPath(new Path(absPath));
    FileStatus status = new FileStatus(meta.fileSize(), /*isDir=*/false,
        /*blockReplication=*/1, /*blockSize=*/128 * 1024 * 1024,
        /*modificationTime=*/meta.creationTimeEpochMillis(), filePath);
    String relPath = FileSystemUtil.relativizePathNoThrow(filePath, tableLoc);
    String absolute = relPath == null ? filePath.toString() : null;
    FileSystem fs = filePath.getFileSystem(FileSystemUtil.getConfiguration());
    // HdfsScanNode skips zero-block FDs on block-location filesystems (HDFS). Mirror
    // Iceberg: load locations when available, else createWithNoBlocks for object stores.
    if (!FileSystemUtil.supportsStorageIds(fs)) {
      return FileDescriptor.createWithNoBlocks(status, relPath, absolute);
    }
    BlockLocation[] locations = fs.getFileBlockLocations(status, 0, status.getLen());
    AtomicLong numUnknownDiskIds = new AtomicLong(0);
    return FileDescriptor.create(status, relPath, locations, hostIndex,
        status.isEncrypted(), status.isErasureCoded(), numUnknownDiskIds, absolute);
  }

  private static String fileAbsolutePath(DataSplit dataSplit, DataFileMeta meta) {
    if (meta.externalPath().isPresent()) return meta.externalPath().get();
    String bucketPath = dataSplit.bucketPath();
    if (bucketPath == null || bucketPath.isEmpty()) return meta.fileName();
    if (bucketPath.endsWith("/")) return bucketPath + meta.fileName();
    return bucketPath + "/" + meta.fileName();
  }

  private static String partitionKey(List<TColumnValue> partVals) {
    if (partVals == null || partVals.isEmpty()) return "";
    StringBuilder sb = new StringBuilder();
    for (TColumnValue v : partVals) {
      sb.append('\0').append(String.valueOf(v));
    }
    return sb.toString();
  }

  private static List<LiteralExpr> toPartitionLiterals(FePaimonTable table,
      List<TColumnValue> partVals) throws IOException {
    if (partVals == null || partVals.isEmpty()) return Collections.emptyList();
    List<LiteralExpr> result = new ArrayList<>(partVals.size());
    int numClustering = table.getNumClusteringCols();
    Preconditions.checkState(partVals.size() == numClustering,
        "partition value count %s != clustering cols %s", partVals.size(), numClustering);
    try {
      for (int i = 0; i < partVals.size(); ++i) {
        Type type = table.getColumns().get(i).getType();
        TColumnValue v = partVals.get(i);
        if (isNullColumnValue(v)) {
          result.add(NullLiteral.create(type));
        } else {
          result.add(LiteralExpr.createFromUnescapedStr(literalString(v), type));
        }
      }
    } catch (AnalysisException e) {
      throw new IOException("Failed to convert Paimon partition values to literals", e);
    }
    return result;
  }

  private static boolean isNullColumnValue(TColumnValue v) {
    return v == null || !(v.isSetBool_val() || v.isSetByte_val() || v.isSetShort_val()
        || v.isSetInt_val() || v.isSetLong_val() || v.isSetDouble_val()
        || v.isSetString_val() || v.isSetBinary_val() || v.isSetTimestamp_val()
        || v.isSetDecimal_val() || v.isSetDate_val());
  }

  private static String literalString(TColumnValue v) {
    if (v.isSetBool_val()) return Boolean.toString(v.bool_val);
    if (v.isSetByte_val()) return Byte.toString(v.byte_val);
    if (v.isSetShort_val()) return Short.toString(v.short_val);
    if (v.isSetInt_val()) return Integer.toString(v.int_val);
    if (v.isSetLong_val()) return Long.toString(v.long_val);
    if (v.isSetDouble_val()) return Double.toString(v.double_val);
    if (v.isSetString_val()) return v.string_val;
    throw new IllegalStateException("Unexpected empty TColumnValue");
  }

  private static final class PartitionAccum {
    final List<TColumnValue> partVals;
    final List<FileDescriptor> files = new ArrayList<>();
    long numRows = 0;

    PartitionAccum(List<TColumnValue> partVals) {
      this.partVals = partVals == null ? Collections.emptyList() : partVals;
    }
  }
}

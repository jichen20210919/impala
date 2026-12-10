// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.impala.planner.paimon;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.impala.analysis.LiteralExpr;
import org.apache.impala.analysis.TableName;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeDb;
import org.apache.impala.catalog.FeFsPartition;
import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.HdfsStorageDescriptor;
import org.apache.impala.catalog.PrunablePartition;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.thrift.TCatalogObjectType;
import org.apache.impala.thrift.THdfsFileFormat;
import org.apache.impala.thrift.THdfsPartitionLocation;
import org.apache.impala.thrift.THdfsStorageDescriptor;
import org.apache.impala.thrift.TImpalaTableType;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TTableDescriptor;
import org.apache.impala.thrift.TTableStats;
import org.apache.impala.util.ListMap;
import org.apache.impala.util.MetaStoreUtil;
import org.apache.paimon.table.DataTable;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Lightweight {@link FeFsTable} shell for a future Paimon HDFS scan. The analyzed
 * table remains a {@link FePaimonTable}. This adapter supplies one synthetic
 * partition, the table location, and the host index. Per-file format lives on
 * {@link org.apache.impala.catalog.paimon.PaimonFileDescriptor}; a mixed
 * Parquet/ORC/Avro scan does not collapse onto one partition format.
 */
public final class PaimonFsTableAdapter implements FeFsTable {
  private static final long PARTITION_ID = 0L;

  private final FePaimonTable base_;
  private final String location_;
  private final ImmutableSet<HdfsFileFormat> fileFormats_;
  private final ListMap<TNetworkAddress> hostIndex_;
  private final PaimonFsPartition partition_;

  public PaimonFsTableAdapter(FePaimonTable base, Set<HdfsFileFormat> scanFormats) {
    this(base, scanFormats, /* hostIndex */ null);
  }

  /**
   * @param hostIndex catalog host index when file metadata was loaded in
   *     catalogd; null creates an empty index for on-demand loads
   */
  public PaimonFsTableAdapter(FePaimonTable base, Set<HdfsFileFormat> scanFormats,
      ListMap<TNetworkAddress> hostIndex) {
    base_ = Preconditions.checkNotNull(base);
    Preconditions.checkArgument(scanFormats != null && !scanFormats.isEmpty(),
        "Paimon HDFS scan requires at least one file format");
    for (HdfsFileFormat format : scanFormats) {
      Preconditions.checkArgument(isColumnarFormat(format),
          "Unsupported Paimon HDFS format %s", format);
    }
    fileFormats_ = ImmutableSet.copyOf(scanFormats);
    hostIndex_ = hostIndex != null ? hostIndex : new ListMap<>();
    Preconditions.checkState(base.getPaimonApiTable() instanceof DataTable);
    location_ = ((DataTable) base.getPaimonApiTable()).location().toString();
    partition_ = new PaimonFsPartition(this, PARTITION_ID, location_,
        partitionShell(fileFormats_));
  }

  public FeFsPartition getSyntheticPartition() { return partition_; }

  /**
   * One format uses that format as the shell. Mixed scans use Parquet only as
   * a placeholder; scanners must read each file's FlatBuffer format.
   */
  static HdfsFileFormat partitionShell(Set<HdfsFileFormat> formats) {
    if (formats.size() == 1) return formats.iterator().next();
    return HdfsFileFormat.PARQUET;
  }

  private static boolean isColumnarFormat(HdfsFileFormat format) {
    return format == HdfsFileFormat.PARQUET || format == HdfsFileFormat.ORC
        || format == HdfsFileFormat.AVRO;
  }

  // --- FeTable ---
  @Override
  public boolean isLoaded() { return base_.isLoaded(); }
  @Override
  public Table getMetaStoreTable() { return base_.getMetaStoreTable(); }
  @Override
  public String getStorageHandlerClassName() {
    return base_.getStorageHandlerClassName();
  }
  @Override
  public TCatalogObjectType getCatalogObjectType() {
    return base_.getCatalogObjectType();
  }
  @Override
  public FeDb getDb() { return base_.getDb(); }
  @Override
  public String getName() { return base_.getName(); }
  @Override
  public String getFullName() { return base_.getFullName(); }
  @Override
  public TableName getTableName() { return base_.getTableName(); }
  @Override
  public List<Column> getColumns() { return base_.getColumns(); }
  @Override
  public List<String> getColumnNames() { return base_.getColumnNames(); }
  @Override
  public List<Column> getClusteringColumns() { return base_.getClusteringColumns(); }
  @Override
  public List<Column> getNonClusteringColumns() {
    return base_.getNonClusteringColumns();
  }
  @Override
  public int getNumClusteringCols() { return base_.getNumClusteringCols(); }
  @Override
  public boolean isClusteringColumn(Column c) { return base_.isClusteringColumn(c); }
  @Override
  public Column getColumn(String name) { return base_.getColumn(name); }
  @Override
  public List<Column> getColumnsInHiveOrder() { return base_.getColumnsInHiveOrder(); }
  @Override
  public TTableStats getTTableStats() { return base_.getTTableStats(); }
  @Override
  public long getNumRows() { return base_.getNumRows(); }
  @Override
  public TTableDescriptor toThriftDescriptor(
      int tableId, Set<Long> referencedPartitions) {
    return base_.toThriftDescriptor(tableId, referencedPartitions);
  }
  @Override
  public long getCatalogVersion() { return base_.getCatalogVersion(); }
  @Override
  public long getLastLoadedTimeMs() { return base_.getLastLoadedTimeMs(); }
  @Override
  public TImpalaTableType getTableType() { return base_.getTableType(); }
  @Override
  public String getTableComment() { return base_.getTableComment(); }
  @Override
  public String getOwnerUser() { return base_.getOwnerUser(); }
  @Override
  public org.apache.impala.catalog.ArrayType getType() { return base_.getType(); }
  @Override
  public long getWriteId() { return base_.getWriteId(); }
  @Override
  public org.apache.hadoop.hive.common.ValidWriteIdList getValidWriteIds() {
    return base_.getValidWriteIds();
  }

  // --- FeFsTable ---
  @Override
  public boolean isCacheable() { return false; }
  @Override
  public boolean isLocationCacheable() { return false; }
  @Override
  public boolean isMarkedCached() { return false; }
  @Override
  public String getLocation() { return location_; }
  @Override
  public String getNullPartitionKeyValue() {
    return MetaStoreUtil.DEFAULT_NULL_PARTITION_KEY_VALUE;
  }
  @Override
  public String getHdfsBaseDir() { return location_; }
  @Override
  public FileSystemUtil.FsType getFsType() {
    String scheme = new Path(location_).toUri().getScheme();
    Preconditions.checkNotNull(scheme, "Cannot get scheme from path %s", location_);
    return FileSystemUtil.FsType.getFsType(scheme);
  }
  @Override
  public long getTotalHdfsBytes() {
    return base_.getTTableStats() == null ? 0 : base_.getTTableStats().total_file_bytes;
  }
  @Override
  public boolean usesAvroSchemaOverride() { return false; }
  @Override
  public Set<HdfsFileFormat> getFileFormats() { return fileFormats_; }
  @Override
  public boolean hasWriteAccessToBaseDir() { return false; }
  @Override
  public String getFirstLocationWithoutWriteAccess() { return location_; }
  @Override
  public Collection<? extends PrunablePartition> getPartitions() {
    return ImmutableList.of(partition_);
  }
  @Override
  public Set<Long> getPartitionIds() { return ImmutableSet.of(PARTITION_ID); }
  @Override
  public Map<Long, ? extends PrunablePartition> getPartitionMap() {
    return ImmutableMap.of(PARTITION_ID, partition_);
  }
  @Override
  public TreeMap<LiteralExpr, Set<Long>> getPartitionValueMap(int col) {
    return new TreeMap<>();
  }
  @Override
  public Set<Long> getNullPartitionIds(int colIdx) { return Collections.emptySet(); }
  @Override
  public List<? extends FeFsPartition> loadPartitions(Collection<Long> ids) {
    Preconditions.checkArgument(ids.size() == 1 && ids.contains(PARTITION_ID));
    return ImmutableList.of(partition_);
  }
  @Override
  public ListMap<TNetworkAddress> getHostIndex() { return hostIndex_; }

  /** One filesystem partition used as the HDFS scan shell. */
  static final class PaimonFsPartition implements FeFsPartition {
    private final PaimonFsTableAdapter table_;
    private final long id_;
    private final String location_;
    private final HdfsFileFormat format_;
    private final HdfsStorageDescriptor sd_;

    PaimonFsPartition(PaimonFsTableAdapter table, long id, String location,
        HdfsFileFormat format) {
      table_ = table;
      id_ = id;
      location_ = location;
      format_ = format;
      THdfsStorageDescriptor tSd = new THdfsStorageDescriptor();
      tSd.setFileFormat(toThriftFormat(format));
      tSd.setBlockSize(0);
      sd_ = HdfsStorageDescriptor.fromThrift(tSd, table.getFullName());
    }

    private static THdfsFileFormat toThriftFormat(HdfsFileFormat format) {
      switch (format) {
        case ORC: return THdfsFileFormat.ORC;
        case AVRO: return THdfsFileFormat.AVRO;
        case PARQUET: return THdfsFileFormat.PARQUET;
        default:
          throw new IllegalArgumentException(
              "Unsupported Paimon HDFS shell format " + format);
      }
    }

    @Override
    public long getId() { return id_; }
    @Override
    public List<LiteralExpr> getPartitionValues() { return Collections.emptyList(); }
    @Override
    public String getPartitionName() { return ""; }
    @Override
    public FeFsTable getTable() { return table_; }
    @Override
    public ListMap<TNetworkAddress> getHostIndex() { return table_.getHostIndex(); }
    @Override
    public FileSystemUtil.FsType getFsType() { return table_.getFsType(); }
    @Override
    public List<org.apache.impala.catalog.FileDescriptor> getFileDescriptors() {
      return Collections.emptyList();
    }
    @Override
    public List<org.apache.impala.catalog.FileDescriptor> getInsertFileDescriptors() {
      return Collections.emptyList();
    }
    @Override
    public List<org.apache.impala.catalog.FileDescriptor> getDeleteFileDescriptors() {
      return Collections.emptyList();
    }
    @Override
    public boolean hasFileDescriptors() { return false; }
    @Override
    public int getNumFileDescriptors() { return 0; }
    @Override
    public String getLocation() { return location_; }
    @Override
    public THdfsPartitionLocation getLocationAsThrift() {
      THdfsPartitionLocation loc = new THdfsPartitionLocation();
      loc.setPrefix_index(-1);
      loc.setSuffix(location_);
      return loc;
    }
    @Override
    public org.apache.hadoop.fs.Path getLocationPath() {
      return new org.apache.hadoop.fs.Path(location_);
    }
    @Override
    public org.apache.impala.thrift.TAccessLevel getAccessLevel() {
      return org.apache.impala.thrift.TAccessLevel.READ_WRITE;
    }
    @Override
    public boolean isCacheable() { return false; }
    @Override
    public boolean isMarkedCached() { return false; }
    @Override
    public HdfsStorageDescriptor getInputFormatDescriptor() { return sd_; }
    @Override
    public HdfsFileFormat getFileFormat() { return format_; }
    @Override
    public org.apache.impala.thrift.TPartitionStats getPartitionStats() { return null; }
    @Override
    public boolean hasIncrementalStats() { return false; }
    @Override
    public byte[] getPartitionStatsCompressed() { return null; }
    @Override
    public long getSize() { return 0; }
    @Override
    public long getNumRows() { return table_.getNumRows(); }
    @Override
    public LiteralExpr getPartitionValue(int pos) {
      throw new IndexOutOfBoundsException("unpartitioned");
    }
    @Override
    public Map<String, String> getParameters() { return Collections.emptyMap(); }
    @Override
    public long getWriteId() { return -1; }
    @Override
    public FeFsPartition genInsertDeltaPartition() { return this; }
    @Override
    public FeFsPartition genDeleteDeltaPartition() { return this; }
  }
}

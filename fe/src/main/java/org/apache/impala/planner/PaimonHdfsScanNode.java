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

package org.apache.impala.planner;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;

import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.MultiAggregateInfo;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.catalog.FeFsPartition;
import org.apache.impala.catalog.FileDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.planner.paimon.PaimonFsTableAdapter;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.impala.thrift.TFileSplitGeneratorSpec;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TScanRange;
import org.apache.impala.util.ListMap;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Impala HDFS columnar scan of a Paimon table ({@code PAIMON_SCAN_TYPE=NATIVE_HDFS}).
 * Emits {@code HDFS_SCAN_NODE} ranges from Paimon {@link RawFile}s so
 * {@code HdfsParquetScanner} / {@code HdfsOrcScanner} read the data files. When a
 * data file has a {@link DeletionFile}, the FlatBuffer-encoded DV metadata is
 * attached to the scan range for {@link PaimonDeleteNode}.
 */
public class PaimonHdfsScanNode extends HdfsScanNode {
  private final List<FileDescriptor> fileDescs_;
  /** Absolute data-file path → encoded {@code FbPaimonDeletionVector}. */
  private final Map<String, ByteBuffer> pathToDv_;

  public PaimonHdfsScanNode(PlanNodeId id, TableRef tblRef, List<Expr> conjuncts,
      MultiAggregateInfo aggInfo, FePaimonTable table, List<PaimonSplit> splits)
      throws ImpalaRuntimeException {
    this(id, tblRef, conjuncts, aggInfo, buildAdapterAndFiles(table, splits));
  }

  private PaimonHdfsScanNode(PlanNodeId id, TableRef tblRef, List<Expr> conjuncts,
      MultiAggregateInfo aggInfo, AdapterAndFiles built) {
    super(id, tblRef.getDesc(), "SCAN " + built.adapter.getFsType(), built.adapter,
        conjuncts, Collections.singletonList(built.adapter.getSyntheticPartition()),
        tblRef, aggInfo, null, false, new ScanNodeHelperImpl(aggInfo));
    fileDescs_ = built.fileDescs;
    pathToDv_ = built.pathToDv;
    Preconditions.checkState(partitions_.size() == 1);
  }

  /** True when at least one planned data file has a deletion vector. */
  public boolean hasDeletionVectors() { return !pathToDv_.isEmpty(); }

  @Override
  protected List<FileDescriptor> getFileDescriptorsWithLimit(
      FeFsPartition partition, boolean fsHasBlocks, long limit) {
    if (limit != -1 && fileDescs_.size() > limit) {
      return new ArrayList<>(fileDescs_.subList(0, (int) limit));
    }
    return new ArrayList<>(fileDescs_);
  }

  @Override
  protected void populateFileFormats() throws ImpalaRuntimeException {
    fileFormats_.add(partitions_.get(0).getFileFormat());
  }

  @Override
  protected void decorateScanRange(FileDescriptor fileDesc, TScanRange scanRange) {
    applyDeletionVector(fileDesc, scanRange::setPaimon_deletion_vector);
  }

  @Override
  protected void decorateSplitSpec(FileDescriptor fileDesc,
      TFileSplitGeneratorSpec splitSpec) {
    applyDeletionVector(fileDesc, splitSpec::setPaimon_deletion_vector);
  }

  private void applyDeletionVector(FileDescriptor fileDesc,
      Consumer<ByteBuffer> dvSetter) {
    String absPath = fileDesc.getAbsolutePath(tbl_.getLocation());
    ByteBuffer dv = pathToDv_.get(absPath);
    if (dv != null) dvSetter.accept(dv.duplicate());
  }

  private static AdapterAndFiles buildAdapterAndFiles(
      FePaimonTable table, List<PaimonSplit> splits) throws ImpalaRuntimeException {
    List<RawFile> rawFiles = Lists.newArrayList();
    List<DeletionFile> deletionFiles = Lists.newArrayList();
    HdfsFileFormat format = HdfsFileFormat.PARQUET;
    for (PaimonSplit paimonSplit : splits) {
      for (Split split : paimonSplit.getSplit()) {
        if (split instanceof IndexedSplit) {
          throw new ImpalaRuntimeException(
              "Paimon HDFS scan does not support indexed splits");
        }
        if (!(split instanceof DataSplit)) {
          throw new ImpalaRuntimeException(
              "Paimon HDFS scan requires DataSplit, got " + split.getClass());
        }
        DataSplit dataSplit = (DataSplit) split;
        Optional<List<RawFile>> converted = dataSplit.convertToRawFiles();
        if (!dataSplit.rawConvertible() || !converted.isPresent()) {
          throw new ImpalaRuntimeException(
              "Paimon HDFS scan requires raw-convertible splits");
        }
        List<RawFile> raws = converted.get();
        List<DeletionFile> dels = dataSplit.deletionFiles().orElse(null);
        if (dels != null && dels.size() != raws.size()) {
          throw new ImpalaRuntimeException(
              "Paimon deletionFiles size does not match data files");
        }
        for (int i = 0; i < raws.size(); ++i) {
          RawFile raw = raws.get(i);
          rawFiles.add(raw);
          deletionFiles.add(dels == null ? null : dels.get(i));
          format = formatFromRaw(raw.format());
        }
      }
    }
    PaimonFsTableAdapter adapter = new PaimonFsTableAdapter(table, format);
    List<FileDescriptor> fds = Lists.newArrayListWithCapacity(rawFiles.size());
    Map<String, ByteBuffer> pathToDv = Maps.newHashMap();
    String base = adapter.getLocation();
    AtomicLong numUnknownDiskIds = new AtomicLong(0);
    for (int i = 0; i < rawFiles.size(); ++i) {
      RawFile raw = rawFiles.get(i);
      FileDescriptor fd = toFileDescriptor(raw, base, adapter.getHostIndex(),
          numUnknownDiskIds);
      fds.add(fd);
      DeletionFile del = deletionFiles.get(i);
      if (del != null) {
        long cardinality = del.cardinality() == null ? 0L : del.cardinality();
        pathToDv.put(fd.getAbsolutePath(base),
            PaimonUtil.createFbPaimonDeletionVector(
                del.path(), del.offset(), del.length(), cardinality));
      }
    }
    return new AdapterAndFiles(adapter, fds, pathToDv);
  }

  private static HdfsFileFormat formatFromRaw(String format)
      throws ImpalaRuntimeException {
    if (format == null || format.isEmpty()) return HdfsFileFormat.PARQUET;
    String normalized = format.toLowerCase(Locale.ROOT);
    if ("parquet".equals(normalized)) return HdfsFileFormat.PARQUET;
    if ("orc".equals(normalized)) return HdfsFileFormat.ORC;
    throw new ImpalaRuntimeException(
        "Paimon HDFS scan unsupported format: " + format);
  }

  /**
   * Builds a {@link FileDescriptor} for a Paimon {@link RawFile}. On filesystems that
   * expose block locations (HDFS), loads real {@link FileStatus} and block locations so
   * {@link HdfsScanNode} schedules ranges (mtime must be &gt; 0 for the BE scanner).
   * Object stores keep the no-blocks path with a synthetic positive mtime.
   */
  private static FileDescriptor toFileDescriptor(RawFile raw, String tableLocation,
      ListMap<TNetworkAddress> hostIndex, AtomicLong numUnknownDiskIds)
      throws ImpalaRuntimeException {
    Path path = new Path(raw.path());
    String absPath = path.toString();
    String relPath = absPath;
    if (absPath.startsWith(tableLocation)) {
      relPath = absPath.substring(tableLocation.length());
      if (relPath.startsWith("/")) relPath = relPath.substring(1);
    }
    try {
      FileSystem fs = path.getFileSystem(FileSystemUtil.getConfiguration());
      if (!FileSystemUtil.supportsStorageIds(fs)) {
        // BE ScanRange requires mtime > 0; RawFile does not expose mtime.
        FileStatus status = new FileStatus(raw.fileSize(), false, 1,
            FileDescriptor.MIN_SYNTHETIC_BLOCK_SIZE, 1L, path);
        return FileDescriptor.createWithNoBlocks(status, relPath, absPath);
      }
      FileStatus status = fs.getFileStatus(path);
      BlockLocation[] locations = status.getLen() == 0 ? null :
          fs.getFileBlockLocations(status, 0, status.getLen());
      return FileDescriptor.create(status, relPath, locations, hostIndex,
          status.isEncrypted(), status.isErasureCoded(), numUnknownDiskIds, absPath);
    } catch (IOException e) {
      throw new ImpalaRuntimeException(
          "Failed to load block locations for Paimon file: " + absPath, e);
    }
  }

  private static final class AdapterAndFiles {
    final PaimonFsTableAdapter adapter;
    final List<FileDescriptor> fileDescs;
    final Map<String, ByteBuffer> pathToDv;
    AdapterAndFiles(PaimonFsTableAdapter adapter, List<FileDescriptor> fileDescs,
        Map<String, ByteBuffer> pathToDv) {
      this.adapter = adapter;
      this.fileDescs = fileDescs;
      this.pathToDv = pathToDv;
    }
  }
}

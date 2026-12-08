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

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.MultiAggregateInfo;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.catalog.FeFsPartition;
import org.apache.impala.catalog.FileDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonFileDescriptor;
import org.apache.impala.catalog.paimon.PaimonFileMetadataLoader;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.planner.paimon.PaimonFsTableAdapter;
import org.apache.impala.planner.paimon.PaimonScanPlanContext;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.impala.thrift.TFileSplitGeneratorSpec;
import org.apache.impala.thrift.TScanRange;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Forced {@code PAIMON_SCAN_TYPE=NATIVE_HDFS} scan of raw Parquet files with no
 * deletion vector. Emits {@code HDFS_SCAN_NODE} ranges so {@code HdfsParquetScanner}
 * writes Impala tuples directly. Partition values are denormalized onto each range
 * via {@code FbPaimonSplitMetadata}. Delete vectors and ORC are not wired here.
 */
public class PaimonNativeHdfsScanNode extends HdfsScanNode {
  private final List<FileDescriptor> fileDescs_;
  /** Identity map: planned file → encoded {@code FbSplitFileMetadata}. */
  private final Map<FileDescriptor, ByteBuffer> fileMetadata_;

  public PaimonNativeHdfsScanNode(PlanNodeId id, TableRef tblRef, List<Expr> conjuncts,
      MultiAggregateInfo aggInfo, FePaimonTable table, PaimonScanPlanContext planCtx)
      throws ImpalaRuntimeException {
    this(id, tblRef, conjuncts, aggInfo, build(table, planCtx));
  }

  private PaimonNativeHdfsScanNode(PlanNodeId id, TableRef tblRef, List<Expr> conjuncts,
      MultiAggregateInfo aggInfo, Built built) {
    super(id, tblRef.getDesc(), "SCAN " + built.adapter.getFsType(), built.adapter,
        conjuncts, Collections.singletonList(built.adapter.getSyntheticPartition()),
        tblRef, aggInfo, null, false, new ScanNodeHelperImpl(aggInfo));
    fileDescs_ = built.fileDescs;
    fileMetadata_ = built.fileMetadata;
    Preconditions.checkState(partitions_.size() == 1);
    built.table.enableNativeHdfsDescriptor();
  }

  /**
   * Partition keys are not classic HDFS clustering columns, so they are not
   * stripped before this node. Residual conjuncts, stats predicates, and
   * runtime filters stay on the scan and are evaluated by
   * {@code HdfsColumnarScanner::ProcessScratchBatch}. Partition values are
   * filled into the per-file template tuple, not the synthetic partition.
   */
  @Override
  public void init(Analyzer analyzer) throws ImpalaException {
    if (!conjuncts_.isEmpty()) {
      analyzer.materializeSlots(conjuncts_);
    }
    super.init(analyzer);
  }

  @Override
  protected boolean supportsPaimonMinMaxFilter() { return true; }

  @Override
  protected List<FileDescriptor> getFileDescriptorsWithLimit(
      FeFsPartition partition, boolean fsHasBlocks, long limit) {
    List<FileDescriptor> fileDescs = new ArrayList<>();
    for (FileDescriptor fd : fileDescs_) {
      if ((fsHasBlocks && fd.getNumFileBlocks() == 0)
          || (!fsHasBlocks && fd.getFileLength() <= 0)) {
        continue;
      }
      fileDescs.add(fd);
      if (limit != -1 && fileDescs.size() == limit) break;
    }
    return fileDescs;
  }

  @Override
  protected void decorateScanRange(FileDescriptor fileDesc, TScanRange scanRange) {
    ByteBuffer meta = fileMetadata_.get(fileDesc);
    if (meta != null) scanRange.setFile_metadata(meta.duplicate());
  }

  @Override
  protected void decorateSplitSpec(FileDescriptor fileDesc,
      TFileSplitGeneratorSpec splitSpec) {
    ByteBuffer meta = fileMetadata_.get(fileDesc);
    if (meta != null && splitSpec.isSetFile_desc()) {
      splitSpec.getFile_desc().setFile_metadata(meta.duplicate());
    }
  }

  private static Built build(FePaimonTable table, PaimonScanPlanContext planCtx)
      throws ImpalaRuntimeException {
    Preconditions.checkNotNull(planCtx);
    Preconditions.checkState(table.getPaimonApiTable() instanceof DataTable);
    PaimonFsTableAdapter adapter = new PaimonFsTableAdapter(table,
        EnumSet.of(HdfsFileFormat.PARQUET));
    PaimonFileMetadataLoader loader =
        new PaimonFileMetadataLoader(table.getPaimonApiTable());
    List<FileDescriptor> fileDescs = new ArrayList<>();
    Map<FileDescriptor, ByteBuffer> metadata =
        new IdentityHashMap<>();
    List<PaimonSplit> splits = planCtx.getPaimonSplits();
    if (splits != null) {
      for (PaimonSplit paimonSplit : splits) {
        if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
        for (Split split : paimonSplit.getSplit()) {
          if (!(split instanceof DataSplit)) {
            throw new ImpalaRuntimeException(
                "Paimon NATIVE_HDFS scan requires DataSplit, got "
                    + split.getClass().getName());
          }
          DataSplit dataSplit = (DataSplit) split;
          Optional<List<RawFile>> converted = dataSplit.convertToRawFiles();
          if (!dataSplit.rawConvertible() || !converted.isPresent()) {
            throw new ImpalaRuntimeException(
                "Paimon NATIVE_HDFS scan requires raw-convertible splits");
          }
          List<DeletionFile> deletionFiles =
              dataSplit.deletionFiles().orElse(null);
          List<PaimonFileDescriptor> loaded = loader.loadSplit(dataSplit,
              converted.get(), deletionFiles, adapter.getHostIndex());
          for (PaimonFileDescriptor fd : loaded) {
            if (fd.fileFormat() != HdfsFileFormat.PARQUET) {
              throw new ImpalaRuntimeException(
                  "Paimon NATIVE_HDFS Parquet path does not read "
                      + fd.fileFormat());
            }
            if (fd.deletionVector() != null) {
              throw new ImpalaRuntimeException(
                  "Paimon NATIVE_HDFS deletion vectors are not wired");
            }
            fileDescs.add(fd.fileDescriptor());
            metadata.put(fd.fileDescriptor(), fd.splitFileMetadata());
          }
        }
      }
    }
    return new Built(table, adapter, fileDescs, metadata);
  }

  private static final class Built {
    final FePaimonTable table;
    final PaimonFsTableAdapter adapter;
    final List<FileDescriptor> fileDescs;
    final Map<FileDescriptor, ByteBuffer> fileMetadata;

    Built(FePaimonTable table, PaimonFsTableAdapter adapter,
        List<FileDescriptor> fileDescs, Map<FileDescriptor, ByteBuffer> fileMetadata) {
      this.table = table;
      this.adapter = adapter;
      this.fileDescs = fileDescs;
      this.fileMetadata = fileMetadata;
    }
  }
}

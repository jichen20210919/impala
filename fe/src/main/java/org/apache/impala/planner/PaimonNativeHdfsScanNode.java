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
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.catalog.FeFsPartition;
import org.apache.impala.catalog.FileDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonAvroSchemas;
import org.apache.impala.catalog.paimon.PaimonContentFileStore;
import org.apache.impala.catalog.paimon.PaimonFileDescriptor;
import org.apache.impala.catalog.paimon.PaimonFileMetadataLoader;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.util.ListMap;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.planner.paimon.PaimonAvroDvRangePolicy;
import org.apache.impala.planner.paimon.PaimonFsTableAdapter;
import org.apache.impala.planner.paimon.PaimonScanPlanContext;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.impala.thrift.TFileSplitGeneratorSpec;
import org.apache.impala.thrift.TScanRange;
import org.apache.impala.thrift.TVirtualColumnType;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * {@code PAIMON_SCAN_TYPE=NATIVE_HDFS} scan of raw Parquet, ORC, and Avro
 * files. Emits {@code HDFS_SCAN_NODE} ranges so {@code HdfsParquetScanner},
 * {@code HdfsOrcScanner}, and {@code HdfsAvroScanner} write Impala tuples
 * directly. Each file keeps its own format. The backend already selects the
 * scanner from per-file Paimon metadata. Partition values and any deletion
 * vector are denormalized onto
 * each range via {@code FbPaimonSplitMetadata}. An Avro file with a deletion
 * vector is one scan range covering the whole file. This node does not
 * filter deleted rows; {@link PaimonDeleteNode} does that when
 * {@link #hasDeletionVectors()} is true.
 */
public class PaimonNativeHdfsScanNode extends HdfsScanNode {
  private static final Logger LOG =
      LoggerFactory.getLogger(PaimonNativeHdfsScanNode.class);

  private final List<FileDescriptor> fileDescs_;
  /** Identity map: planned file → encoded {@code FbSplitFileMetadata}. */
  private final Map<FileDescriptor, ByteBuffer> fileMetadata_;
  /** Formats of the planned files, not the synthetic partition shell. */
  private final Set<HdfsFileFormat> scanFormats_;
  /** True when at least one planned file carries a deletion vector. */
  private final boolean hasDeletionVectors_;
  /**
   * Avro files with a deletion vector. Each is planned as one full-file
   * range. Identity set: the same descriptors are returned to the scan.
   */
  private final Set<FileDescriptor> fullFileAvroDvFiles_;
  /** Every Avro file. Used when the tuple projects {@code FILE__POSITION}. */
  private final Set<FileDescriptor> avroFiles_;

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
    scanFormats_ = built.formats;
    hasDeletionVectors_ = built.hasDeletionVectors;
    fullFileAvroDvFiles_ = built.fullFileAvroDvFiles;
    avroFiles_ = built.avroFiles;
    Preconditions.checkState(partitions_.size() == 1);
    built.table.enableNativeHdfsDescriptor();
  }

  /** True when a {@link PaimonDeleteNode} must wrap this scan. */
  public boolean hasDeletionVectors() { return hasDeletionVectors_; }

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

  /** Codegen, stats predicates, and thrift file_formats follow the files. */
  @Override
  protected void populateFileFormats() {
    fileFormats_.addAll(scanFormats_);
  }

  @Override
  protected void setAllFormatFlags(boolean allParquet, boolean allColumnarFormat) {
    // Avro is not a columnar scanner. A mixed Parquet/ORC/Avro plan still
    // lists every format in file_formats, and each format is codegen'd on
    // its own. allColumnarFormat only changes scan CPU cost and row-level
    // runtime-filter cardinality reduction.
    boolean onlyParquet = fileFormats_.size() == 1
        && fileFormats_.contains(HdfsFileFormat.PARQUET);
    super.setAllFormatFlags(onlyParquet, allColumnarFormats(fileFormats_));
  }

  /**
   * True when every selected format uses a columnar scanner. Avro is absent
   * from {@link HdfsScanNode#VALID_COLUMNAR_FORMATS}.
   */
  public static boolean allColumnarFormats(Set<HdfsFileFormat> formats) {
    return formats != null && !formats.isEmpty()
        && VALID_COLUMNAR_FORMATS.containsAll(formats);
  }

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
  protected boolean forceFullFileScanRange(FileDescriptor fileDesc) {
    if (fullFileAvroDvFiles_.contains(fileDesc)) return true;
    // FILE__POSITION is file-global. A split Avro range cannot start at
    // record 0, so any Avro file that projects the slot is one full file.
    return avroFiles_.contains(fileDesc) && tupleHasFilePosition();
  }

  private boolean tupleHasFilePosition() {
    if (desc_ == null || desc_.getSlots() == null) return false;
    for (SlotDescriptor slot : desc_.getSlots()) {
      if (slot.isMaterialized()
          && slot.getVirtualColumnType() == TVirtualColumnType.FILE_POSITION) {
        return true;
      }
    }
    return false;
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
    Set<HdfsFileFormat> formats = collectFormats(planCtx);
    if (formats.isEmpty()) formats.add(shellFormat(table));
    if (formats.contains(HdfsFileFormat.AVRO)
        && PaimonAvroSchemas.tryReaderSchemaJson(table) == null) {
      throw new ImpalaRuntimeException("UNSUPPORTED_FILE_SCHEMA:avro-reader-schema");
    }
    PaimonContentFileStore fileStore = table.getContentFileStore();
    ListMap<TNetworkAddress> hostIndex = table.getHostIndex();
    PaimonFsTableAdapter adapter =
        new PaimonFsTableAdapter(table, formats, hostIndex);
    // On-demand loader only for catalog cache misses (time travel / incomplete load).
    PaimonFileMetadataLoader onDemandLoader =
        new PaimonFileMetadataLoader(table.getPaimonApiTable());
    List<FileDescriptor> fileDescs = new ArrayList<>();
    Map<FileDescriptor, ByteBuffer> metadata = new IdentityHashMap<>();
    Set<FileDescriptor> fullFileAvroDv = Collections.newSetFromMap(
        new IdentityHashMap<FileDescriptor, Boolean>());
    Set<FileDescriptor> avroFiles = Collections.newSetFromMap(
        new IdentityHashMap<FileDescriptor, Boolean>());
    boolean hasDeletionVectors = false;
    int cacheMisses = 0;
    List<PaimonSplit> splits = planCtx.getPaimonSplits();
    if (splits != null) {
      for (PaimonSplit paimonSplit : splits) {
        if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
        for (Split split : paimonSplit.getSplit()) {
          DataSplit dataSplit = (DataSplit) split;
          Optional<List<RawFile>> converted = dataSplit.convertToRawFiles();
          List<DeletionFile> deletionFiles =
              dataSplit.deletionFiles().orElse(null);
          List<RawFile> rawFiles = converted.get();
          for (int i = 0; i < rawFiles.size(); ++i) {
            RawFile raw = rawFiles.get(i);
            if (raw == null) continue;
            String canonical = PaimonFileMetadataLoader.canonicalPath(raw.path());
            PaimonFileDescriptor fd =
                fileStore == null ? null : fileStore.getByPath(canonical);
            if (fd == null) {
              ++cacheMisses;
              DeletionFile deletion =
                  deletionFiles == null ? null : deletionFiles.get(i);
              List<PaimonFileDescriptor> loaded = onDemandLoader.loadSplit(dataSplit,
                  Collections.singletonList(raw),
                  deletion == null ? null : Collections.singletonList(deletion),
                  adapter.getHostIndex());
              Preconditions.checkState(loaded.size() == 1);
              fd = loaded.get(0);
              if (fileStore != null) fileStore.putOld(fd);
            }
            if (fd.deletionVector() != null) hasDeletionVectors = true;
            if (fd.fileFormat() == HdfsFileFormat.AVRO) {
              avroFiles.add(fd.fileDescriptor());
              if (PaimonAvroDvRangePolicy.requiresFullFileScanRange(
                  true, fd.deletionVector() != null)) {
                fullFileAvroDv.add(fd.fileDescriptor());
              }
            }
            fileDescs.add(fd.fileDescriptor());
            metadata.put(fd.fileDescriptor(), fd.splitFileMetadata());
          }
        }
      }
    }
    if (cacheMisses > 0) {
      LOG.info("Paimon file descriptors loaded on demand during planning: {}",
          cacheMisses);
    }
    return new Built(table, adapter, fileDescs, metadata, formats,
        hasDeletionVectors, fullFileAvroDv, avroFiles);
  }

  /** Parquet, ORC, and Avro. Validates splits before the adapter is built. */
  private static Set<HdfsFileFormat> collectFormats(PaimonScanPlanContext planCtx)
      throws ImpalaRuntimeException {
    Set<HdfsFileFormat> formats = EnumSet.noneOf(HdfsFileFormat.class);
    List<PaimonSplit> splits = planCtx.getPaimonSplits();
    if (splits == null) return formats;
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
        for (RawFile raw : converted.get()) {
          if (raw == null) continue;
          HdfsFileFormat format = PaimonUtil.toHdfsFileFormatOrNull(raw.format());
          if (format != HdfsFileFormat.PARQUET && format != HdfsFileFormat.ORC
              && format != HdfsFileFormat.AVRO) {
            throw new ImpalaRuntimeException(
                "Paimon NATIVE_HDFS does not read " + raw.format());
          }
          formats.add(format);
        }
      }
    }
    return formats;
  }

  /** Table option when the snapshot has no data files. Unknown options are Parquet. */
  private static HdfsFileFormat shellFormat(FePaimonTable table) {
    String option = new CoreOptions(table.getPaimonApiTable().options())
        .fileFormatString();
    HdfsFileFormat format = PaimonUtil.toHdfsFileFormatOrNull(option);
    if (format == HdfsFileFormat.PARQUET || format == HdfsFileFormat.ORC
        || format == HdfsFileFormat.AVRO) {
      return format;
    }
    return HdfsFileFormat.PARQUET;
  }

  private static final class Built {
    final FePaimonTable table;
    final PaimonFsTableAdapter adapter;
    final List<FileDescriptor> fileDescs;
    final Map<FileDescriptor, ByteBuffer> fileMetadata;
    final Set<HdfsFileFormat> formats;
    final boolean hasDeletionVectors;
    final Set<FileDescriptor> fullFileAvroDvFiles;
    final Set<FileDescriptor> avroFiles;

    Built(FePaimonTable table, PaimonFsTableAdapter adapter,
        List<FileDescriptor> fileDescs, Map<FileDescriptor, ByteBuffer> fileMetadata,
        Set<HdfsFileFormat> formats, boolean hasDeletionVectors,
        Set<FileDescriptor> fullFileAvroDvFiles, Set<FileDescriptor> avroFiles) {
      this.table = table;
      this.adapter = adapter;
      this.fileDescs = fileDescs;
      this.fileMetadata = fileMetadata;
      this.formats = formats;
      this.hasDeletionVectors = hasDeletionVectors;
      this.fullFileAvroDvFiles = fullFileAvroDvFiles;
      this.avroFiles = avroFiles;
    }
  }
}

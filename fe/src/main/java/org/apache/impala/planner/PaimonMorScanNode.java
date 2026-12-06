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
import com.google.common.collect.Sets;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.Path;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.StructField;
import org.apache.impala.catalog.StructType;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonColumn;
import org.apache.impala.catalog.paimon.PaimonMorSystemColumns;
import org.apache.impala.catalog.paimon.PaimonStructField;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.paimon.PaimonMorEligibility;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.THdfsCompression;
import org.apache.impala.thrift.THdfsFileSplit;
import org.apache.impala.thrift.THdfsScanNode;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TPaimonAggColumn;
import org.apache.impala.thrift.TPaimonMorScanNode;
import org.apache.impala.thrift.TPaimonSequenceGroup;
import org.apache.impala.thrift.TPlanNode;
import org.apache.impala.thrift.TPlanNodeType;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.thrift.TScanRange;
import org.apache.impala.thrift.TScanRangeLocation;
import org.apache.impala.thrift.TScanRangeLocationList;
import org.apache.impala.thrift.TScanRangeSpec;
import org.apache.paimon.CoreOptions;
import org.apache.impala.util.BitUtil;
import org.apache.impala.service.BackendConfig;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.Split;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Impala-native Paimon merge-on-read scan ({@code PAIMON_SCAN_TYPE=NATIVE_MOR}).
 * Each planned {@link DataSplit} stays one merge unit encoded as
 * {@code FbPaimonMergeSplit} on {@code TScanRange.file_metadata}. Files are ordered
 * runs, not independent HDFS scans. Deduplicate / aggregation Parquet/ORC. BE
 * hosts Parquet/ORC scanners via synthetic {@code hdfs_scan_node} fields.
 */
public class PaimonMorScanNode extends ScanNode {
  private static final long SYNTHETIC_PARTITION_ID = 0L;

  private final FePaimonTable table_;
  private final String tableLocation_;
  private final String mergeEngine_;
  private final List<ByteBuffer> mergeSplits_ = Lists.newArrayList();
  /** First data file per merge unit; used for scheduling {@link THdfsFileSplit}. */
  private final List<FileAnchor> firstFiles_ = Lists.newArrayList();
  /** True when any merge-unit file carries a Paimon deletion vector. */
  private final boolean hasDeletionVectors_;

  private static final class FileAnchor {
    final String absPath;
    final String relPath;
    final long fileSize;
    FileAnchor(String absPath, String relPath, long fileSize) {
      this.absPath = absPath;
      this.relPath = relPath;
      this.fileSize = fileSize;
    }
  }

  public PaimonMorScanNode(PlanNodeId id, TableRef tblRef, List<Expr> conjuncts,
      FePaimonTable table, List<PaimonSplit> splits) {
    super(id, tblRef.getDesc(), "SCAN PAIMON MOR", new ScanNodeHelperImpl());
    Preconditions.checkNotNull(table);
    Preconditions.checkNotNull(splits);
    Preconditions.checkNotNull(tblRef);
    table_ = table;
    Table api = table_.getPaimonApiTable();
    Preconditions.checkState(api instanceof DataTable);
    tableLocation_ = ((DataTable) api).location().toString();
    String engine = "deduplicate";
    if (api.options() != null) {
      String opt = api.options().get(CoreOptions.MERGE_ENGINE.key());
      if (opt != null && !opt.isEmpty()) engine = opt.toLowerCase();
    }
    mergeEngine_ = engine;
    conjuncts_ = conjuncts;
    long splitId = 0;
    boolean hasDv = false;
    for (PaimonSplit paimonSplit : splits) {
      for (Split split : paimonSplit.getSplit()) {
        Preconditions.checkState(split instanceof DataSplit);
        DataSplit dataSplit = (DataSplit) split;
        if (!hasDv && dataSplit.deletionFiles().isPresent()) {
          for (DeletionFile del : dataSplit.deletionFiles().get()) {
            if (del != null) {
              hasDv = true;
              break;
            }
          }
        }
        mergeSplits_.add(PaimonUtil.createFbPaimonMergeSplit(
            api, dataSplit, splitId++));
        firstFiles_.add(anchorFromDataSplit(dataSplit));
      }
    }
    hasDeletionVectors_ = hasDv;
    Preconditions.checkState(mergeSplits_.size() == firstFiles_.size());
  }

  private FileAnchor anchorFromDataSplit(DataSplit dataSplit) {
    List<DataFileMeta> files = dataSplit.dataFiles();
    Preconditions.checkState(files != null && !files.isEmpty(),
        "NATIVE_MOR merge unit requires at least one data file");
    DataFileMeta meta = files.get(0);
    String path = meta.fileName();
    if (dataSplit.bucketPath() != null) {
      path = dataSplit.bucketPath() + "/" + meta.fileName();
    }
    String relPath = path;
    if (path.startsWith(tableLocation_)) {
      relPath = path.substring(tableLocation_.length());
      if (relPath.startsWith("/")) relPath = relPath.substring(1);
    }
    return new FileAnchor(path, relPath, meta.fileSize());
  }

  @Override
  public void init(Analyzer analyzer) throws ImpalaException {
    conjuncts_ = orderConjunctsByCost(conjuncts_);
    if (!conjuncts_.isEmpty()) analyzer.materializeSlots(conjuncts_);
    // Merge-aware projection: keep output/conjunct slots from analysis, then force
    // only fields required for ordered merge (PKs, system cols, DV position,
    // sequence-group columns). Unused value columns stay non-materialized.
    materializeMorRequiredSlots(analyzer);
    computeScanRangeLocations(analyzer);
    computeMemLayout(analyzer);
    computeStats(analyzer);
  }

  /**
   * Force merge-required slots into the scan tuple without reading every value
   * column. Catalog StructType is shared across queries, so system columns are
   * appended on a TupleDescriptor-local copy before Path resolution.
   */
  private void materializeMorRequiredSlots(Analyzer analyzer)
      throws AnalysisException {
    StructType original = desc_.getType();
    Preconditions.checkNotNull(original);
    List<PaimonColumn> sysCols =
        PaimonMorSystemColumns.create(original.getFields().size());
    StructType extended = new StructType();
    for (StructField field : original.getFields()) {
      extended.addField(field);
    }
    for (PaimonColumn sys : sysCols) {
      extended.addField(new PaimonStructField(sys.getName(), sys.getType(),
          sys.getComment(), sys.getFieldId(), sys.isNullable()));
    }
    desc_.setType(extended);
    for (PaimonColumn sys : sysCols) {
      materializeColumn(analyzer, sys.getName());
    }
    Table api = table_.getPaimonApiTable();
    if (api.primaryKeys() != null) {
      for (String pk : api.primaryKeys()) {
        materializeColumn(analyzer, pk);
      }
    }
    if ("partial-update".equals(mergeEngine_) && api instanceof DataTable) {
      DataTable dataTable = (DataTable) api;
      Map<String, String> options = dataTable.options() == null
          ? Collections.emptyMap() : dataTable.options();
      for (Map.Entry<String, List<String>> e :
          PaimonMorEligibility.parseSequenceGroups(options).entrySet()) {
        for (String seq : e.getKey().split(",")) {
          materializeColumn(analyzer, seq.trim());
        }
        for (String col : e.getValue()) materializeColumn(analyzer, col);
      }
      for (String col : PaimonMorEligibility.removeRecordOnSequenceGroup(dataTable)) {
        materializeColumn(analyzer, col);
      }
    }
    // FILE__POSITION is optional: FePaimonTable lacks INPUT__FILE__NAME, so we do
    // not call PaimonDeleteNode.addDataVirtualPositionSlots. Ordered full-file
    // runs use sequential positions when the virtual slot is absent.
  }

  private void materializeColumn(Analyzer analyzer, String colName)
      throws AnalysisException {
    if (colName == null || colName.isEmpty()) return;
    Path path = new Path(desc_, Lists.newArrayList(colName));
    Preconditions.checkState(path.resolve(),
        "failed to resolve MOR required column %s", colName);
    analyzer.registerSlotRef(path).setIsMaterialized(true);
  }

  private void computeScanRangeLocations(Analyzer analyzer) {
    scanRangeSpecs_ = new TScanRangeSpec();
    TNetworkAddress local = new TNetworkAddress("localhost", -1);
    int hostIdx = analyzer.getHostIndex().getOrAddIndex(local);
    int pathHash = tableLocation_.hashCode();
    for (int i = 0; i < mergeSplits_.size(); ++i) {
      FileAnchor anchor = firstFiles_.get(i);
      TScanRange scanRange = new TScanRange();
      // Scheduling stub: first file of the merge unit. BE reads FbPaimonMergeSplit
      // from file_metadata and opens every run file itself.
      THdfsFileSplit hdfsSplit = new THdfsFileSplit(anchor.relPath, /* offset */ 0L,
          Math.max(anchor.fileSize, 0L), SYNTHETIC_PARTITION_ID,
          Math.max(anchor.fileSize, 0L), THdfsCompression.NONE,
          /* mtime */ 1L, pathHash);
      hdfsSplit.setAbsolute_path(anchor.absPath);
      scanRange.setHdfs_file_split(hdfsSplit);
      scanRange.setFile_metadata(mergeSplits_.get(i).duplicate());
      TScanRangeLocationList locs = new TScanRangeLocationList();
      locs.setScan_range(scanRange);
      locs.addToLocations(new TScanRangeLocation(hostIdx));
      scanRangeSpecs_.addToConcrete_ranges(locs);
    }
  }

  @Override
  public void computeStats(Analyzer analyzer) {
    super.computeStats(analyzer);
    inputCardinality_ = mergeSplits_.isEmpty() ? 0 : -1;
    cardinality_ = inputCardinality_;
    if (cardinality_ >= 0) {
      cardinality_ = applyConjunctsSelectivity(cardinality_);
      cardinality_ = capCardinalityAtLimit(cardinality_);
    }
    numNodes_ = numInstances_ = 1;
    if (scanRangeSpecs_ != null && scanRangeSpecs_.isSetConcrete_ranges()) {
      numNodes_ = numInstances_ =
          Math.max(1, scanRangeSpecs_.getConcrete_rangesSize());
    }
  }

  @Override
  protected void toThrift(TPlanNode msg) {
    msg.node_type = TPlanNodeType.PAIMON_MOR_SCAN_NODE;
    // Synthetic HdfsScanNode fields so BE can host Parquet/ORC scanners.
    // Must use setter so TPlanNode.__isset.hdfs_scan_node is set for the BE.
    THdfsScanNode hdfs = new THdfsScanNode(desc_.getId().asInt(), Sets.newHashSet());
    hdfs.setUse_mt_scan_node(true);
    hdfs.setIs_partition_key_scan(false);
    hdfs.addToFile_formats(HdfsFileFormat.PARQUET.toThrift());
    hdfs.addToFile_formats(HdfsFileFormat.ORC.toThrift());
    msg.setHdfs_scan_node(hdfs);
    // Always set merge_splits (required thrift field), including empty lists for
    // empty snapshots so serialization does not leave the field unset.
    TPaimonMorScanNode mor = new TPaimonMorScanNode(Lists.newArrayList());
    for (ByteBuffer split : mergeSplits_) {
      mor.addToMerge_splits(split.duplicate());
    }
    Table api = table_.getPaimonApiTable();
    if (api.primaryKeys() != null) {
      for (String pk : api.primaryKeys()) {
        mor.addToPrimary_key_columns(pk.toLowerCase());
      }
    }
    mor.setMerge_engine(mergeEngine_);
    if (api instanceof DataTable) {
      DataTable dataTable = (DataTable) api;
      if ("aggregation".equals(mergeEngine_)) {
        for (java.util.Map.Entry<String, String> e :
            PaimonMorEligibility.resolveAggColumns(dataTable).entrySet()) {
          mor.addToAgg_columns(new TPaimonAggColumn(e.getKey(), e.getValue()));
        }
        mor.setRemove_record_on_delete(
            PaimonMorEligibility.aggregationRemoveRecordOnDelete(dataTable));
      } else if ("partial-update".equals(mergeEngine_)) {
        mor.setRemove_record_on_delete(
            PaimonMorEligibility.partialUpdateRemoveRecordOnDelete(dataTable));
        mor.setIgnore_delete(PaimonMorEligibility.ignoreDelete(dataTable));
        Map<String, String> options = dataTable.options() == null
            ? Collections.emptyMap() : dataTable.options();
        for (Map.Entry<String, List<String>> e :
            PaimonMorEligibility.parseSequenceGroups(options).entrySet()) {
          TPaimonSequenceGroup sg = new TPaimonSequenceGroup();
          for (String seq : e.getKey().split(",")) {
            sg.addToSequence_columns(seq.trim());
          }
          for (String col : e.getValue()) sg.addToProtected_columns(col);
          mor.addToSequence_groups(sg);
        }
        for (String col :
            PaimonMorEligibility.removeRecordOnSequenceGroup(dataTable)) {
          mor.addToRemove_record_on_sequence_group(col);
        }
      } else if ("first-row".equals(mergeEngine_)) {
        mor.setIgnore_delete(PaimonMorEligibility.ignoreDelete(dataTable));
      }
    }
    msg.setPaimon_mor_scan_node(mor);
  }

  @Override
  public void computeProcessingCost(TQueryOptions queryOptions) {
    processingCost_ = computeDefaultProcessingCost();
  }

  @Override
  public void computeNodeResourceProfile(TQueryOptions queryOptions) {
    // Parquet ordered-run readers need I/O buffers (MT GetNext path).
    long ioBuffer = BitUtil.roundUpToPowerOf2(BackendConfig.INSTANCE.getReadSize());
    long minReservation = ioBuffer * 2;
    nodeResourceProfile_ = new ResourceProfileBuilder()
        .setMemEstimateBytes(minReservation * 2)
        .setMinMemReservationBytes(minReservation)
        .setThreadReservation(0)
        .build();
  }

  @Override
  protected String getNodeExplainString(String prefix, String detailPrefix,
      TExplainLevel detailLevel) {
    StringBuilder output = new StringBuilder();
    output.append(String.format("%s%s:%s [%s]\n", prefix, id_.toString(), displayName_,
        table_.getFullName()));
    if (detailLevel.ordinal() >= TExplainLevel.STANDARD.ordinal()) {
      output.append(detailPrefix)
          .append("merge units: ").append(mergeSplits_.size()).append("\n");
      output.append(detailPrefix).append("merge engine: ").append(mergeEngine_)
          .append("\n");
      if (hasDeletionVectors_) {
        output.append(detailPrefix).append("deletion vectors: present\n");
      }
      if (!conjuncts_.isEmpty()) {
        output.append(detailPrefix)
            .append("predicates (after merge): ")
            .append(Expr.getExplainString(conjuncts_, detailLevel)).append("\n");
      }
    }
    return output.toString();
  }
}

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

package org.apache.impala.planner;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.Path;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.StructField;
import org.apache.impala.catalog.StructType;
import org.apache.impala.catalog.paimon.FePaimonBranchSupport;
import org.apache.impala.catalog.paimon.FePaimonSnapshotSupport;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonColumn;
import org.apache.impala.catalog.paimon.PaimonTimeTravelTable;
import org.apache.impala.catalog.paimon.PaimonMorSystemColumns;
import org.apache.impala.catalog.paimon.PaimonStructField;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.paimon.PaimonMorEligibility;
import org.apache.impala.service.BackendConfig;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.TPaimonAggColumn;
import org.apache.impala.thrift.TPaimonSequenceGroup;
import org.apache.impala.thrift.THdfsCompression;
import org.apache.impala.thrift.THdfsFileSplit;
import org.apache.impala.thrift.THdfsScanNode;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TPaimonMorScanNode;
import org.apache.impala.thrift.TPlanNode;
import org.apache.impala.thrift.TPlanNodeType;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.thrift.TScanRange;
import org.apache.impala.thrift.TScanRangeLocation;
import org.apache.impala.thrift.TScanRangeLocationList;
import org.apache.impala.thrift.TScanRangeSpec;
import org.apache.impala.util.BitUtil;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Direct NATIVE_HDFS merge. Each DataSplit is one merge unit. Dedup and
 * thin aggregation are executed. The
 * FlatBuffer is carried on {@link TPaimonMorScanNode}, not on
 * {@code TScanRange.file_metadata}. The scheduling range is the first file
 * only; the backend opens every file in the unit.
 */
public class PaimonMorScanNode extends ScanNode {
  private static final long SYNTHETIC_PARTITION_ID = 0L;

  private final FePaimonTable table_;
  private final String mergeEngine_;
  private final List<ByteBuffer> mergeSplits_ = Lists.newArrayList();
  private final List<String> anchorPaths_ = Lists.newArrayList();
  private final List<Long> anchorSizes_ = Lists.newArrayList();

  public PaimonMorScanNode(PlanNodeId id, TableRef tblRef, List<Expr> conjuncts,
      FePaimonTable table, List<org.apache.impala.planner.paimon.PaimonSplit> splits) {
    super(id, tblRef.getDesc(), "SCAN PAIMON MOR", new ScanNodeHelperImpl());
    Preconditions.checkNotNull(table);
    table_ = table;
    table_.enableNativeHdfsDescriptor();
    table_.enableMorSystemColumns();
    conjuncts_ = conjuncts;
    Table api = table_.getPaimonApiTable();
    mergeEngine_ = PaimonMorEligibility.mergeEngine(
        api.options() == null ? Collections.emptyMap() : api.options());
    long splitId = 0;
    for (org.apache.impala.planner.paimon.PaimonSplit paimonSplit : splits) {
      for (Split split : paimonSplit.getSplit()) {
        Preconditions.checkState(split instanceof DataSplit);
        DataSplit dataSplit = (DataSplit) split;
        if (dataSplit.dataFiles() == null || dataSplit.dataFiles().isEmpty()) {
          continue;
        }
        mergeSplits_.add(PaimonUtil.createFbPaimonMergeSplit(api, dataSplit, splitId++));
        DataFileMeta meta = dataSplit.dataFiles().get(0);
        String path = meta.fileName();
        if (dataSplit.bucketPath() != null) {
          path = dataSplit.bucketPath() + "/" + meta.fileName();
        }
        anchorPaths_.add(path);
        anchorSizes_.add(Math.max(meta.fileSize(), 0L));
      }
    }
  }

  @Override
  public void init(Analyzer analyzer) throws ImpalaException {
    setDisableCodegen(true);
    super.init(analyzer);
    conjuncts_ = orderConjunctsByCost(conjuncts_);
    if (!conjuncts_.isEmpty()) analyzer.materializeSlots(conjuncts_);
    materializeMorRequiredSlots(analyzer);
    computeScanRangeLocations(analyzer);
    computeMemLayout(analyzer);
    computeStats(analyzer);
  }

  private void materializeMorRequiredSlots(Analyzer analyzer)
      throws AnalysisException {
    StructType original = desc_.getType();
    Preconditions.checkNotNull(original);
    List<PaimonColumn> sysCols =
        PaimonMorSystemColumns.create(original.getFields().size());
    StructType extended = new StructType();
    for (StructField field : original.getFields()) extended.addField(field);
    for (PaimonColumn sys : sysCols) {
      extended.addField(new PaimonStructField(sys.getName(), sys.getType(),
          sys.getComment(), sys.getFieldId(), sys.isNullable()));
    }
    desc_.setType(extended);
    for (PaimonColumn sys : sysCols) materializeColumn(analyzer, sys.getName());
    Table api = table_.getPaimonApiTable();
    if (api.primaryKeys() != null) {
      for (String pk : api.primaryKeys()) materializeColumn(analyzer, pk);
    }
    if ("partial-update".equals(mergeEngine_) && api instanceof DataTable) {
      Map<String, String> options = api.options() == null
          ? Collections.emptyMap() : api.options();
      for (Map.Entry<String, java.util.List<String>> entry :
          PaimonMorEligibility.parseSequenceGroups(options).entrySet()) {
        for (String seq : entry.getKey().split(",")) {
          materializeColumn(analyzer, seq.trim());
        }
        for (String col : entry.getValue()) materializeColumn(analyzer, col);
      }
    }
  }

  private void materializeColumn(Analyzer analyzer, String colName)
      throws AnalysisException {
    if (colName == null || colName.isEmpty()) return;
    Path path = new Path(desc_, Lists.newArrayList(colName));
    if (!path.resolve()) {
      path = new Path(desc_, Lists.newArrayList(colName.toLowerCase()));
      Preconditions.checkState(path.resolve(),
          "failed to resolve MOR required column %s", colName);
    }
    analyzer.registerSlotRef(path).setIsMaterialized(true);
  }

  private void computeScanRangeLocations(Analyzer analyzer) {
    scanRangeSpecs_ = new TScanRangeSpec();
    TNetworkAddress local = new TNetworkAddress("localhost", -1);
    int hostIdx = analyzer.getHostIndex().getOrAddIndex(local);
    int pathHash = table_.getPaimonApiTable() instanceof
        org.apache.paimon.table.DataTable
        ? ((org.apache.paimon.table.DataTable) table_.getPaimonApiTable())
            .location().toString().hashCode()
        : 0;
    for (int i = 0; i < anchorPaths_.size(); ++i) {
      String path = anchorPaths_.get(i);
      long size = anchorSizes_.get(i);
      TScanRange scanRange = new TScanRange();
      // Same path as the FlatBuffer file so the backend can match the unit.
      // file_metadata stays unset: that buffer is FbSplitFileMetadata.
      THdfsFileSplit hdfsSplit = new THdfsFileSplit(path, /* offset */ 0L, size,
          SYNTHETIC_PARTITION_ID, size, THdfsCompression.NONE, /* mtime */ 1L,
          pathHash);
      hdfsSplit.setAbsolute_path(path);
      scanRange.setHdfs_file_split(hdfsSplit);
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
    THdfsScanNode hdfs = new THdfsScanNode(desc_.getId().asInt(), Sets.newHashSet());
    hdfs.setUse_mt_scan_node(true);
    hdfs.setIs_partition_key_scan(false);
    hdfs.addToFile_formats(HdfsFileFormat.PARQUET.toThrift());
    msg.setHdfs_scan_node(hdfs);
    TPaimonMorScanNode mor = new TPaimonMorScanNode(Lists.newArrayList());
    for (ByteBuffer split : mergeSplits_) mor.addToMerge_splits(split.duplicate());
    Table api = table_.getPaimonApiTable();
    if (api.primaryKeys() != null) {
      for (String pk : api.primaryKeys()) mor.addToPrimary_keys(pk.toLowerCase());
    }
    mor.setMerge_engine(mergeEngine_);
    if ("aggregation".equals(mergeEngine_) && api instanceof DataTable) {
      DataTable dataTable = (DataTable) api;
      for (Map.Entry<String, String> entry :
          PaimonMorEligibility.resolveAggColumns(dataTable).entrySet()) {
        mor.addToAgg_columns(new TPaimonAggColumn(
            entry.getKey(), entry.getValue()));
      }
      mor.setRemove_record_on_delete(
          PaimonMorEligibility.aggregationRemoveRecordOnDelete(dataTable));
    } else if ("first-row".equals(mergeEngine_) && api instanceof DataTable) {
      mor.setIgnore_delete(
          PaimonMorEligibility.ignoreDelete((DataTable) api));
    } else if ("partial-update".equals(mergeEngine_) && api instanceof DataTable) {
      DataTable dataTable = (DataTable) api;
      mor.setRemove_record_on_delete(
          PaimonMorEligibility.partialUpdateRemoveRecordOnDelete(dataTable));
      mor.setIgnore_delete(PaimonMorEligibility.ignoreDelete(dataTable));
      Map<String, String> options = dataTable.options() == null
          ? Collections.emptyMap() : dataTable.options();
      for (Map.Entry<String, java.util.List<String>> entry :
          PaimonMorEligibility.parseSequenceGroups(options).entrySet()) {
        TPaimonSequenceGroup group = new TPaimonSequenceGroup(
            Lists.newArrayList(), Lists.newArrayList());
        for (String seq : entry.getKey().split(",")) {
          group.addToSequence_columns(seq.trim());
        }
        for (String col : entry.getValue()) group.addToProtected_columns(col);
        mor.addToSequence_groups(group);
      }
      for (String col :
          PaimonMorEligibility.removeRecordOnSequenceGroup(dataTable)) {
        mor.addToRemove_record_on_sequence_group(col);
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
      if (table_ instanceof FePaimonBranchSupport) {
        output.append(detailPrefix).append("branch: ")
            .append(((FePaimonBranchSupport) table_).getBranchName()).append("\n");
      } else if (table_ instanceof PaimonTimeTravelTable) {
        FePaimonTable travelBase = ((PaimonTimeTravelTable) table_).getBase();
        if (travelBase instanceof FePaimonBranchSupport) {
          output.append(detailPrefix).append("branch: ")
              .append(((FePaimonBranchSupport) travelBase).getBranchName())
              .append("\n");
        }
      }
      if (table_ instanceof FePaimonSnapshotSupport) {
        output.append(detailPrefix).append("snapshot id: ")
            .append(((FePaimonSnapshotSupport) table_).snapshotId()).append("\n");
        if (table_ instanceof PaimonTimeTravelTable) {
          String tag = ((PaimonTimeTravelTable) table_).getTagName();
          if (tag != null) {
            output.append(detailPrefix).append("tag: ").append(tag).append("\n");
          }
        }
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

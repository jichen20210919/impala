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

import com.google.common.base.MoreObjects;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;

import org.apache.commons.lang3.SerializationUtils;
import org.apache.impala.analysis.AggregateInfo;
import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.ExprSubstitutionMap;
import org.apache.impala.analysis.FunctionCallExpr;
import org.apache.impala.analysis.FunctionName;
import org.apache.impala.analysis.FunctionParams;
import org.apache.impala.analysis.MultiAggregateInfo;
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.SlotRef;
import org.apache.impala.analysis.SortInfo;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.paimon.FePaimonIncrementalSupport;
import org.apache.impala.catalog.paimon.FePaimonMetaSupport;
import org.apache.impala.catalog.paimon.FePaimonSnapshotSupport;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.FePaimonBranchSupport;
import org.apache.impala.catalog.paimon.PaimonColumn;
import org.apache.impala.catalog.paimon.PaimonMetaTable;
import org.apache.impala.catalog.paimon.PaimonScanOptions;
import org.apache.impala.catalog.paimon.PaimonTimeTravelTable;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.common.ThriftSerializationCtx;
import org.apache.impala.planner.paimon.PaimonJniReadFilter;
import org.apache.impala.planner.paimon.PaimonPredicateToThrift;
import org.apache.impala.planner.paimon.PaimonScanPlanContext;
import org.apache.impala.planner.paimon.PaimonScanRouter;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.impala.planner.paimon.PredicateExtractor;
import org.apache.impala.thrift.TColumnValue;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TPaimonJNIScanSetting;
import org.apache.impala.thrift.TPaimonNativeScanSetting;
import org.apache.impala.thrift.TPaimonPredicate;
import org.apache.impala.thrift.TPaimonScanNode;
import org.apache.impala.thrift.TPaimonScanType;
import org.apache.impala.thrift.TPaimonScanTypeMode;
import org.apache.impala.thrift.TPaimonTopN;
import org.apache.impala.thrift.TPlanNode;
import org.apache.impala.thrift.TPlanNodeType;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.thrift.TScanRange;
import org.apache.impala.thrift.TScanRangeLocation;
import org.apache.impala.thrift.TScanRangeLocationList;
import org.apache.impala.thrift.TScanRangeSpec;
import org.apache.impala.thrift.TVirtualColumnType;
import org.apache.impala.util.ExecutorMembershipSnapshot;
import org.apache.impala.util.paimon.PaimonStatsAggregator;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.SortValue;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.PushDownUtils;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Jni-based scan node of a single paimon table.
 */
public class PaimonScanNode extends ScanNode {
  private final static Logger LOG = LoggerFactory.getLogger(PaimonScanNode.class);
  private final static long PAIMON_ROW_AVG_SIZE_OVERHEAD = 4L;
  // FeTable object.
  private final FePaimonTable table_;

  // paimon table object.
  // May be replaced in init() when PAIMON_SCAN_OPTIONS overrides are applied.
  private Table paimonApiTable_;

  // Indexes for the set of hosts that will be used for the query.
  // From analyzer.getHostIndex().getIndex(address)
  private final Set<Integer> hostIndexSet_ = new HashSet<>();
  // Array of top level field ids used for top level column scan pruning.
  private int[] projection_;
  // top level field id map
  private final Set<Integer> fieldIdMap_ = Sets.newHashSet();
  // Number of row tracking fields (_ROW_ID, _SEQUENCE_NUMBER) read by the scan.
  private int numRowTrackingColumns_ = 0;
  // Splits generated for paimon scanning during planning stage.
  private List<Split> splits_;
  // ExtractedPredicates object used to hold expressions that
  // can be pushed down to paimon table.
  private PredicateExtractor.ExtractedPredicates extractedPredicates_ =
      new PredicateExtractor.ExtractedPredicates();

  // Scan ranges built from the planned splits. Empty when the table has no files.
  private List<PaimonSplit> paimonSplits_;
  // True when the scan uses the native reader. AUTO and NATIVE both require the
  // capability router to pass.
  private boolean useNativeScan_ = false;
  // When useNativeScan_ is false, a short reason for the explain plan. Null when native
  // scan was selected.
  private String nativeScanFallbackReason_;
  // Slot that holds the row count for the count(*) optimization. Null when disabled.
  private SlotDescriptor countStarSlot_ = null;
  // True when every planned split has DataSplit.mergedRowCount() and the backend
  // sums TPaimonSplit.merged_row_count instead of CreateCountReader.
  private boolean countStarMetadata_ = false;
  // True when LIMIT was pushed into ReadBuilder.withLimit for split planning.
  private boolean limitPushed_ = false;
  // Limit value last passed to withLimit, or -1 when not pushed.
  private long pushedLimit_ = -1;
  // Slots and FE-computed values for MIN/MAX metadata optimization.
  private final List<SlotDescriptor> minMaxSlots_ = Lists.newArrayList();
  private final List<TColumnValue> minMaxValues_ = Lists.newArrayList();
  private final List<String> minMaxExplain_ = Lists.newArrayList();
  // TopN pushed into ReadBuilder.withTopN. Null when not pushed.
  private TopN pushedTopN_ = null;
  private String topNExplain_ = null;
  // Parsed PAIMON_SCAN_OPTIONS overrides, or null when none were applied.
  private Map<String, String> scanOptionsExplain_ = null;
  // Shared snapshot/split plan. Set during computeScanRangeLocations, or injected by
  // PaimonScanPlanner so eligibility and execution consume one plan.
  private PaimonScanPlanContext planContext_;
  // If not null, only the data files with these names are scanned (OPTIMIZE TABLE).
  private Set<String> dataFileNames_ = null;

  public PaimonScanNode(PlanNodeId id, TupleDescriptor desc, List<Expr> conjuncts,
      MultiAggregateInfo aggInfo, FePaimonTable table) {
    super(id, desc, "SCAN PAIMON", new ScanNodeHelperImpl());
    conjuncts_ = conjuncts;
    aggInfo_ = aggInfo;
    table_ = table;
    paimonApiTable_ = table.getPaimonApiTable();
  }

  public SlotDescriptor getCountStarSlot() { return countStarSlot_; }

  public boolean hasMinMaxMetadata() { return !minMaxSlots_.isEmpty(); }

  public boolean hasTopNPushdown() { return pushedTopN_ != null; }

  public TPaimonTopN getPushedTopNThrift() {
    if (pushedTopN_ == null) return null;
    SortValue order = pushedTopN_.orders().get(0);
    TPaimonTopN topn = new TPaimonTopN(order.field().index(), order.field().name(),
        order.direction() == SortValue.SortDirection.ASCENDING,
        order.nullOrdering() == SortValue.NullOrdering.NULLS_FIRST, pushedTopN_.limit());
    return topn;
  }

  @Override
  public void init(Analyzer analyzer) throws ImpalaException {
    super.init(analyzer);
    applyPaimonScanOptions(analyzer);
    extractedPredicates_ = new PredicateExtractor.ExtractedPredicates();
    conjuncts_ = orderConjunctsByCost(conjuncts_);
    applyPaimonPredicatePushDownIfAvailable(analyzer);
    // Materialize slots for post-scan conjuncts and for columns referenced only by
    // pushed Paimon predicates (so JNI/native read schema includes filter fields).
    List<Expr> exprsToMaterialize = Lists.newArrayList(conjuncts_);
    exprsToMaterialize.addAll(extractedPredicates_.getPushedExprs());
    analyzer.materializeSlots(exprsToMaterialize);
    // Plan splits and choose native vs JNI before the count(*) slot and mem layout.
    // The slot byte offset requires the layout, and the optimization is native-only.
    computeScanRangeLocations(analyzer);
    choosePaimonTableScanType(analyzer);
    countStarSlot_ =
        helper_.getCountStarOptimizationDescriptor(this, analyzer, conjuncts_);
    enableCountStarMetadataIfPossible();
    applyMinMaxOptimization(analyzer);
    collectProjectionId();
    computeMemLayout(analyzer);
    computePaimonStats(analyzer);
  }

  /**
   * When count(*) is enabled and every planned DataSplit reports mergedRowCount(),
   * stamp those counts onto the scan ranges so the backend can sum them without
   * CreateCountReader. Leaves countStarMetadata_ false when any split lacks a count
   * so the backend keeps the CountReader path.
   */
  private void enableCountStarMetadataIfPossible() {
    countStarMetadata_ = false;
    if (countStarSlot_ == null) return;
    if (paimonSplits_ == null || paimonSplits_.isEmpty()) {
      // Empty table: emit 0 from metadata with no ranges to stamp.
      countStarMetadata_ = true;
      return;
    }
    List<Long> counts = Lists.newArrayListWithCapacity(paimonSplits_.size());
    for (PaimonSplit paimonSplit : paimonSplits_) {
      Long count = mergedRowCountForRange(paimonSplit);
      if (count == null) return;
      counts.add(count);
    }
    countStarMetadata_ = true;
    Preconditions.checkState(scanRangeSpecs_ != null);
    Preconditions.checkState(
        scanRangeSpecs_.getConcrete_rangesSize() == paimonSplits_.size());
    for (int i = 0; i < paimonSplits_.size(); i++) {
      paimonSplits_.get(i).setMergedRowCount(counts.get(i));
      byte[] splitBytes = PaimonSplit.serialize(paimonSplits_.get(i));
      scanRangeSpecs_.getConcrete_ranges().get(i).getScan_range().setPaimon_split(
          splitBytes);
    }
  }

  /**
   * Sum of DataSplit.mergedRowCount() for every split in the range, or null when any
   * entry is not a DataSplit or lacks a merged count. Never falls back to rowCount().
   */
  private static Long mergedRowCountForRange(PaimonSplit paimonSplit) {
    long sum = 0;
    for (Split split : paimonSplit.getSplit()) {
      if (!(split instanceof DataSplit)) return null;
      OptionalLong merged = ((DataSplit) split).mergedRowCount();
      if (!merged.isPresent()) return null;
      sum += merged.getAsLong();
    }
    return sum;
  }

  /**
   * Returns true when count(*) can use paimon-cpp CreateCountReader on the native path.
   * Exact partition predicates may materialize partition columns; those are allowed.
   * GROUP BY is not supported in v1 because CountReader does not fill partition slots.
   */
  @Override
  protected boolean canApplyCountStarOptimization(Analyzer analyzer) {
    if (analyzer.getQueryOptions().paimon_disable_count_star_optimization) {
      return false;
    }
    if (!useNativeScan_) return false;
    if (table_ instanceof FePaimonMetaSupport) return false;
    if (table_ instanceof FePaimonIncrementalSupport) return false;
    if (hasIndexedSplit()) return false;
    if (hasVirtualColumnSlots()) return false;
    if (!hasPartitionColsOnly()) return false;
    // v1: no GROUP BY. Partition columns may be materialized for predicates, but
    // CountReader only writes the stats slot.
    if (hasGroupingExprs()) return false;
    // Replicate ScanNode.canApplyCountStarOptimization() without relying on
    // TupleDescriptor.hasClusteringColsOnly(), which only works for FeFsTable.
    if (analyzer.getNumTableRefs() != 1) return false;
    if (aggInfo_ == null || aggInfo_.getMaterializedAggClasses().size() != 1
        || !aggInfo_.getMaterializedAggClass(0).hasCountStarOnly()) {
      return false;
    }
    return conjuncts_.isEmpty();
  }

  private boolean hasIndexedSplit() {
    if (paimonSplits_ == null) return false;
    return paimonSplits_.stream().anyMatch(PaimonSplit::hasIndexedSplit);
  }

  private boolean hasVirtualColumnSlots() {
    for (SlotDescriptor sd : desc_.getSlots()) {
      if (sd.isVirtualColumn()) return true;
    }
    return false;
  }

  /**
   * True when every materialized slot is a Paimon partition (clustering) column.
   * {@link TupleDescriptor#hasClusteringColsOnly()} only works for {@code FeFsTable}.
   */
  private boolean hasPartitionColsOnly() {
    if (!desc_.hasMaterializedSlots()) return true;
    int numClusteringCols = table_.getNumClusteringCols();
    if (numClusteringCols == 0) return false;
    for (SlotDescriptor slotDesc : desc_.getSlots()) {
      if (!slotDesc.isMaterialized()) continue;
      if (isCountStarOptimizationDescriptor(slotDesc)) continue;
      if (isMinMaxOptimizationDescriptor(slotDesc)) continue;
      if (slotDesc.isVirtualColumn()) return false;
      if (slotDesc.getColumn() == null) return false;
      if (slotDesc.getColumn().getPosition() >= numClusteringCols) return false;
    }
    return true;
  }

  private boolean hasGroupingExprs() {
    if (aggInfo_ == null || aggInfo_.getMaterializedAggClasses().isEmpty()) {
      return false;
    }
    List<Expr> grouping =
        aggInfo_.getMaterializedAggClass(0).getGroupingExprs();
    return grouping != null && !grouping.isEmpty();
  }

  private boolean isMinMaxOptimizationDescriptor(SlotDescriptor desc) {
    return desc.getLabel() != null && desc.getLabel().startsWith("stats: minmax:");
  }

  private boolean deletionVectorsEnabled() {
    return CoreOptions.fromMap(paimonApiTable_.options()).deletionVectorsEnabled();
  }

  /**
   * True when MIN/MAX (+ optional COUNT(*)) can be answered from DataSplit file stats.
   */
  private boolean canApplyMinMaxOptimization(Analyzer analyzer) {
    if (analyzer.getNumTableRefs() != 1) return false;
    if (table_ instanceof FePaimonMetaSupport) return false;
    if (table_ instanceof FePaimonIncrementalSupport) return false;
    if (!(paimonApiTable_ instanceof FileStoreTable)) return false;
    if (PaimonUtil.hasPrimaryKey(paimonApiTable_)) return false;
    if (deletionVectorsEnabled()) return false;
    if (!conjuncts_.isEmpty()) return false;
    if (!runtimeFilters_.isEmpty()) return false;
    if (hasIndexedSplit()) return false;
    if (hasVirtualColumnSlots()) return false;
    if (aggInfo_ == null || aggInfo_.getMaterializedAggClasses().size() != 1) {
      return false;
    }
    AggregateInfo agg = aggInfo_.getMaterializedAggClass(0);
    if (!agg.hasMinMaxOrCountStarOnly()) return false;
    Set<String> minMaxCols = Sets.newHashSet();
    boolean needsCount = false;
    for (FunctionCallExpr fn : agg.getMaterializedAggregateExprs()) {
      String name = fn.getFnName().getFunction().toLowerCase();
      if (name.equals("count")) {
        needsCount = true;
        continue;
      }
      SlotRef slotRef = fn.getChild(0).unwrapSlotRef(false);
      if (slotRef == null || slotRef.getDesc().getColumn() == null) return false;
      if (!(slotRef.getDesc().getColumn() instanceof PaimonColumn)) return false;
      PaimonColumn col = (PaimonColumn) slotRef.getDesc().getColumn();
      DataField field = resolvePaimonField(col.getName());
      if (field == null || !PushDownUtils.minmaxAvailable(field.type())) return false;
      // Use the schema field name: Impala lowercases columns, Paimon does not.
      minMaxCols.add(field.name());
    }
    if (minMaxCols.isEmpty()) return false;
    if (!PaimonStatsAggregator.splitsSupportMinMax(splits_, minMaxCols)) return false;
    if (needsCount) {
      // COUNT(*) in the same agg requires metadata counts on every split.
      // Empty table (no splits) is fine: sum_init_zero yields 0.
      if (paimonSplits_ != null) {
        for (PaimonSplit paimonSplit : paimonSplits_) {
          if (mergedRowCountForRange(paimonSplit) == null) return false;
        }
      }
    }
    return true;
  }

  /**
   * Apply MIN/MAX metadata optimization when eligible. May also create a count(*)
   * slot when COUNT(*) is present alongside MIN/MAX.
   */
  private void applyMinMaxOptimization(Analyzer analyzer) {
    minMaxSlots_.clear();
    minMaxValues_.clear();
    minMaxExplain_.clear();
    if (!canApplyMinMaxOptimization(analyzer)) return;
    AggregateInfo agg = aggInfo_.getMaterializedAggClass(0);
    FileStoreTable fileStoreTable = (FileStoreTable) paimonApiTable_;
    if (optimizedAggSmap_ == null) optimizedAggSmap_ = new ExprSubstitutionMap();
    boolean needsCount = false;
    for (FunctionCallExpr fn : agg.getMaterializedAggregateExprs()) {
      String name = fn.getFnName().getFunction().toLowerCase();
      if (name.equals("count")) {
        needsCount = true;
        continue;
      }
      boolean isMin = name.equals("min");
      SlotRef input = fn.getChild(0).unwrapSlotRef(false);
      PaimonColumn col = (PaimonColumn) input.getDesc().getColumn();
      DataField field = resolvePaimonField(col.getName());
      Preconditions.checkNotNull(field);
      Object bound = PaimonStatsAggregator.aggregateMinMax(
          fileStoreTable, splits_, field, isMin);
      SlotDescriptor sd = analyzer.addSlotDescriptor(desc_);
      sd.setType(input.getType());
      sd.setIsMaterialized(true);
      sd.setIsNullable(true);
      sd.setLabel("stats: minmax:" + col.getName() + ":" + (isMin ? "min" : "max"));
      FunctionCallExpr replacement =
          new FunctionCallExpr(new FunctionName(name), Lists.newArrayList(new SlotRef(sd)));
      replacement.analyzeNoThrow(analyzer);
      optimizedAggSmap_.put(fn, replacement);
      minMaxSlots_.add(sd);
      minMaxValues_.add(PaimonStatsAggregator.toColumnValue(bound, field.type()));
      minMaxExplain_.add(col.getName() + " " + (isMin ? "min" : "max"));
    }
    if (needsCount && countStarSlot_ == null) {
      FunctionCallExpr countFn = new FunctionCallExpr(
          new FunctionName("count"), FunctionParams.createStarParam());
      countFn.analyzeNoThrow(analyzer);
      countStarSlot_ = createCountStarOptimizationDesc(desc_, analyzer);
      FunctionCallExpr sumFn = new FunctionCallExpr(
          "sum_init_zero", Lists.newArrayList(new SlotRef(countStarSlot_)));
      sumFn.analyzeNoThrow(analyzer);
      optimizedAggSmap_.put(countFn, sumFn);
      enableCountStarMetadataIfPossible();
      Preconditions.checkState(countStarMetadata_,
          "MIN/MAX+COUNT(*) requires metadata row counts on every split");
    }
  }

  /**
   * Push ORDER BY col LIMIT n into ReadBuilder.withTopN when eligible. Called from
   * {@link SingleNodePlanner} after the scan is initialized and before distribution.
   */
  public void tryPushTopN(SortInfo sortInfo, long limit, Analyzer analyzer) {
    if (pushedTopN_ != null) return;
    PaimonColumn col = resolveTopNColumn(sortInfo, limit);
    if (col == null) return;
    DataField field = resolvePaimonField(col.getName());
    Preconditions.checkNotNull(field);
    int index = PaimonUtil.getFieldIndexByNameIgnoreCase(
        paimonApiTable_.rowType(), col.getName());
    boolean asc = sortInfo.getIsAscOrder().get(0);
    boolean nullsFirst = sortInfo.getNullsFirst().get(0);
    FieldRef fieldRef = new FieldRef(index, field.name(), field.type());
    SortValue.SortDirection direction =
        asc ? SortValue.SortDirection.ASCENDING : SortValue.SortDirection.DESCENDING;
    SortValue.NullOrdering nullOrdering = nullsFirst ?
        SortValue.NullOrdering.NULLS_FIRST : SortValue.NullOrdering.NULLS_LAST;
    pushedTopN_ = new TopN(fieldRef, direction, nullOrdering, (int) limit);
    topNExplain_ = col.getName() + (asc ? " ASC" : " DESC") + " LIMIT " + limit;
    // TopN replaces unordered LIMIT pushdown.
    limitPushed_ = false;
    pushedLimit_ = -1;
    try {
      hostIndexSet_.clear();
      // Drop the cached shared plan so ReadBuilder.withTopN is applied.
      planContext_ = null;
      computeScanRangeLocations(analyzer);
      if (countStarSlot_ != null) enableCountStarMetadataIfPossible();
      computePaimonStats(analyzer);
    } catch (ImpalaRuntimeException e) {
      throw new IllegalStateException(
          "Failed to replan Paimon splits with TopN pushdown", e);
    }
  }

  /**
   * Resolve the single TopN sort key to a Paimon table column, or null if ineligible.
   * Prefers {@link SortInfo#getOrigSortExprs()} because materialized sort exprs point
   * at the sort tuple rather than the scan column.
   */
  private PaimonColumn resolveTopNColumn(SortInfo sortInfo, long limit) {
    if (sortInfo == null) return null;
    if (limit <= 0 || limit > 100) return null;
    List<Expr> sortExprs = sortInfo.getOrigSortExprs();
    if (sortExprs == null || sortExprs.isEmpty()) sortExprs = sortInfo.getSortExprs();
    if (sortExprs == null || sortExprs.size() != 1) return null;
    if (!conjuncts_.isEmpty()) return null;
    if (!runtimeFilters_.isEmpty()) return null;
    if (table_ instanceof FePaimonMetaSupport) return null;
    if (table_ instanceof FePaimonIncrementalSupport) return null;
    if (PaimonUtil.hasPrimaryKey(paimonApiTable_)) return null;
    if (deletionVectorsEnabled()) return null;
    if (hasIndexedSplit()) return null;
    SlotRef slotRef = sortExprs.get(0).unwrapSlotRef(false);
    if (slotRef == null || slotRef.getDesc().getColumn() == null) return null;
    if (!(slotRef.getDesc().getColumn() instanceof PaimonColumn)) return null;
    PaimonColumn col = (PaimonColumn) slotRef.getDesc().getColumn();
    DataField field = resolvePaimonField(col.getName());
    if (field == null || !PushDownUtils.minmaxAvailable(field.type())) return null;
    return col;
  }

  /**
   * Resolve an Impala column name to the Paimon schema {@link DataField}. Impala
   * lowercases column names while Paimon preserves original casing.
   */
  private DataField resolvePaimonField(String colName) {
    int index =
        PaimonUtil.getFieldIndexByNameIgnoreCase(paimonApiTable_.rowType(), colName);
    if (index < 0) return null;
    return paimonApiTable_.rowType().getFields().get(index);
  }

  // check if push down can be applied to given table.
  protected boolean canApplyPaimonPredicatePushdown() {
    return PaimonUtil.canApplyPredicatePushDown(paimonApiTable_);
  }

  // apply predicate pushdown if available. the expressions that can be pushed down is
  // stored in predicateExtractor.
  protected void applyPaimonPredicatePushDownIfAvailable(Analyzer analyzer) {
    if (!canApplyPaimonPredicatePushdown()) return;
    extractedPredicates_ =
        PredicateExtractor.extractPaimonPredicates(paimonApiTable_, conjuncts_, analyzer);
    conjuncts_ = orderConjunctsByCost(extractedPredicates_.getPostScanExprs());
  }

  public void computePaimonStats(Analyzer analyzer) {
    computeNumNodes(analyzer);
    if (countStarSlot_ != null || hasMinMaxMetadata()) {
      // One stats row per fragment. Estimate with the number of splits (same idea
      // as HDFS footer count(*) using the file count). The merge agg combines
      // partial results.
      inputCardinality_ = cardinality_ = Math.max(splits_.size(), 1);
      avgRowSize_ = 8L * (1 + minMaxSlots_.size());
    } else {
      // Update the cardinality, hint value will be used when table has no stats.
      inputCardinality_ = cardinality_ = estimateTableRowCount();
      cardinality_ = applyConjunctsSelectivity(cardinality_);
      cardinality_ = capCardinalityAtLimit(cardinality_);
      avgRowSize_ = estimateAvgRowSize();
    }
    if (LOG.isTraceEnabled()) {
      LOG.trace("computeStats paimonScan: cardinality=" + Long.toString(cardinality_));
    }
  }

  /**
   * LIMIT is set on the scan after init(). Replan splits with withLimit when eligible
   * and refresh cardinality so it is capped at the limit.
   */
  @Override
  public void computeStats(Analyzer analyzer) {
    super.computeStats(analyzer);
    // PlanNode.init() calls computeStats before PaimonScanNode.init() plans splits.
    // Limit pushdown runs on the later computeStats after setLimit().
    if (splits_ == null) return;
    if (canPushLimitToPaimon() && pushedLimit_ != getLimit()) {
      try {
        hostIndexSet_.clear();
        // Drop the cached shared plan so ReadBuilder.withLimit uses the new LIMIT.
        planContext_ = null;
        computeScanRangeLocations(analyzer);
        if (countStarSlot_ != null) enableCountStarMetadataIfPossible();
      } catch (ImpalaRuntimeException e) {
        throw new IllegalStateException(
            "Failed to replan Paimon splits with LIMIT pushdown", e);
      }
    }
    computePaimonStats(analyzer);
  }

  /**
   * True when the scan LIMIT can be passed to ReadBuilder.withLimit. Residual Impala
   * conjuncts and runtime filters would under-return if the reader stopped early.
   * Pushed Paimon predicates are fine: Paimon applies the limit after those filters.
   * Mutually exclusive with TopN pushdown.
   */
  private boolean canPushLimitToPaimon() {
    if (pushedTopN_ != null) return false;
    if (!hasLimit()) return false;
    if (getLimit() <= 0 || getLimit() > Integer.MAX_VALUE) return false;
    if (!conjuncts_.isEmpty()) return false;
    if (!runtimeFilters_.isEmpty()) return false;
    return true;
  }

  /**
   * Collect and analyze top-level columns.
   */
  public void collectProjectionId() throws AnalysisException {
    List<Integer> projection = new ArrayList<>();
    // Row tracking fields come after the table columns, _ROW_ID first, like in the
    // backend.
    boolean readRowId = false;
    boolean readSequenceNumber = false;
    for (SlotDescriptor sd : desc_.getSlots()) {
      if (isCountStarOptimizationDescriptor(sd)) continue;
      if (isMinMaxOptimizationDescriptor(sd)) continue;
      if (sd.isVirtualColumn()) {
        switch (sd.getVirtualColumnType()) {
          // ROW__KIND is filled by the backend from the row kind of each record.
          case PAIMON_ROW_KIND: continue;
          case PAIMON_ROW_ID: readRowId = true; continue;
          case PAIMON_SEQUENCE_NUMBER: readSequenceNumber = true; continue;
          // File/partition/bucket metadata is filled by the backend on the JNI path.
          case INPUT_FILE_NAME:
          case FILE_POSITION:
          case PARTITION_VALUE_SERIALIZED:
          case BUCKET_ID:
            if (useNativeScan_) {
              throw new AnalysisException("Paimon native scanner does not support "
                  + "virtual column " + sd.getVirtualColumnType() + ".");
            }
            continue;
          default:
            throw new AnalysisException("Paimon Scanner doesn't support virtual column "
                + sd.getVirtualColumnType() + ".");
        }
      }
      // A nested slot, e.g. 's.f', reads its whole top-level column.
      PaimonColumn paimonColumn = (PaimonColumn) table_.getColumns().get(
          sd.getPath().getAbsolutePath().get(0));
      if (table_ instanceof FePaimonMetaSupport
          && paimonColumn.getType().isComplexType()
          && !(table_ instanceof PaimonMetaTable
              && ((PaimonMetaTable) table_).isBinlog())) {
        throw new AnalysisException(String.format(
            "Complex type column '%s' is not supported for Paimon metadata "
            + "table %s.", paimonColumn.getName(), table_.getFullName()));
      }
      if (fieldIdMap_.add(paimonColumn.getFieldId())) {
        projection.add(paimonColumn.getFieldId());
      }
    }
    if (readRowId) {
      projection.add(PaimonUtil.getRowTrackingFieldId(TVirtualColumnType.PAIMON_ROW_ID));
    }
    if (readSequenceNumber) {
      projection.add(
          PaimonUtil.getRowTrackingFieldId(TVirtualColumnType.PAIMON_SEQUENCE_NUMBER));
    }
    numRowTrackingColumns_ = (readRowId ? 1 : 0) + (readSequenceNumber ? 1 : 0);
    projection_ = projection.stream().mapToInt(Integer::intValue).toArray();
    LOG.info(String.format("table %s projection fields: %s", table_.getFullName(),
        Arrays.toString(projection_)));
  }

  protected long estimateSplitRowCount(Split s) {
    if (s instanceof DataSplit) {
      DataSplit dataSplit = (DataSplit) s;
      return dataSplit.mergedRowCount().orElseGet(dataSplit::rowCount);
    }
    return s.rowCount();
  }

  protected long estimateTableRowCount() {
    // fix corner case when no splits
    // is available after predicate pushdown
    // is applied.
    return splits_.stream().map(this::estimateSplitRowCount).reduce(Long::sum)
        .orElse(0L);
  }

  /**
   * Planner row-width estimate. Paimon {@link DataType#defaultSize()} uses the declared
   * max length for BINARY/VARBINARY (often {@link BinaryType#MAX_LENGTH}), which
   * overflows mem estimates and processing cost for narrow Impala BINARY columns.
   */
  static int estimatePaimonFieldPlannerSize(DataType type) {
    DataTypeRoot root = type.getTypeRoot();
    if (root == DataTypeRoot.BINARY || root == DataTypeRoot.VARBINARY) {
      return BinaryType.DEFAULT_LENGTH;
    }
    if (root == DataTypeRoot.VARCHAR) {
      return Math.min(((VarCharType) type).getLength(), VarCharType.DEFAULT_LENGTH);
    }
    if (root == DataTypeRoot.CHAR) {
      return ((CharType) type).getLength();
    }
    return type.defaultSize();
  }

  protected long estimateAvgRowSize() {
    List<DataField> dataColumns = paimonApiTable_.rowType().getFields();
    return dataColumns.stream()
               .filter(df -> fieldIdMap_.contains(df.id()))
               .mapToInt(column -> estimatePaimonFieldPlannerSize(column.type()))
               .sum()
        + numRowTrackingColumns_ * Long.BYTES
        + PAIMON_ROW_AVG_SIZE_OVERHEAD;
  }
  /**
   * Filters used to plan splits. Dynamic runtime filters are applied later on the scan
   * tuple; their values are not known while splits are planned.
   */
  private PaimonJniReadFilter getEffectiveReadFilters() {
    return extractedPredicates_.getReadFilters();
  }

  /**
   * Accepts a shared plan built by {@link PaimonScanPlanner} so eligibility and the
   * existing reader consume the same snapshot/split set. Must be called before
   * {@link #init(Analyzer)}.
   */
  public void setPlanContext(PaimonScanPlanContext planContext) {
    planContext_ = Preconditions.checkNotNull(planContext);
  }

  /**
   * Restricts the scan to the data files with the given names, as OPTIMIZE TABLE reads
   * exactly the files it rewrites. Ignored if a plan context was set. Must be called
   * before {@link #init(Analyzer)}.
   */
  public void setDataFileNames(Set<String> dataFileNames) {
    dataFileNames_ = dataFileNames;
  }

  public PaimonScanPlanContext getPlanContext() { return planContext_; }

  /**
   * Compute the scan range locations for the given table using the scan tokens.
   */
  private void computeScanRangeLocations(Analyzer analyzer)
      throws ImpalaRuntimeException {
    scanRangeSpecs_ = new TScanRangeSpec();
    limitPushed_ = false;
    pushedLimit_ = -1;
    if (planContext_ == null) {
      if (table_ instanceof org.apache.impala.catalog.paimon.PaimonSearchTable) {
        // Vector / full-text search TVF: plan scored IndexedSplits via Paimon search
        // builders. Scored splits force the JNI path in PaimonScanRouter.
        org.apache.impala.planner.paimon.PaimonSearchSpec searchSpec =
            ((org.apache.impala.catalog.paimon.PaimonSearchTable) table_).getSearchSpec();
        List<Split> searchSplits =
            org.apache.impala.planner.paimon.PaimonSearchPlanner.planSearchSplits(
                paimonApiTable_, searchSpec);
        planContext_ = PaimonScanPlanContext.fromPlannedSplits(searchSplits,
            getEffectiveReadFilters(), conjuncts_);
      } else {
        // One shared ReadBuilder plan: filters, optional TopN, else optional limit.
        planContext_ = PaimonScanPlanContext.plan(paimonApiTable_,
            getEffectiveReadFilters(), conjuncts_, pushedTopN_, getLimit(),
            canPushLimitToPaimon(), dataFileNames_);
      }
    }
    splits_ = planContext_.getSplits();
    limitPushed_ = planContext_.isLimitPushed();
    pushedLimit_ = planContext_.getPushedLimit();

    if (splits_.size() <= 0) {
      LOG.info("no paimon data available");
      paimonSplits_ = Collections.emptyList();
      return;
    }

    paimonSplits_ = planContext_.getPaimonSplits();
    for (PaimonSplit paimonSplit : paimonSplits_) {
      paimonSplit.stampRuntimeFilterMetadata(paimonApiTable_);
    }

    for (PaimonSplit paimonSplit : paimonSplits_) {
      List<TScanRangeLocation> locations = new ArrayList<>();
      // TODO: Currently, set to dummy network address for random executor scheduling,
      // don't forget to get actual location for data locality after native table scan
      // is supported.
      //
      {
        TNetworkAddress address = new TNetworkAddress("localhost", 12345);
        // Use the network address to look up the host in the global list
        int hostIndex = analyzer.getHostIndex().getOrAddIndex(address);
        locations.add(new TScanRangeLocation(hostIndex));
        hostIndexSet_.add(hostIndex);
      }

      TScanRange scanRange = new TScanRange();
      byte[] split_data_serialized = PaimonSplit.serialize(paimonSplit);
      scanRange.setPaimon_split(split_data_serialized);
      TScanRangeLocationList locs = new TScanRangeLocationList();
      locs.setScan_range(scanRange);
      locs.setLocations(locations);
      scanRangeSpecs_.addToConcrete_ranges(locs);
    }
  }

  @Override
  public boolean hasStorageLayerConjuncts() {
    return !extractedPredicates_.getReadFilters().getPartitionPredicates().isEmpty()
        || !extractedPredicates_.getReadFilters().getDataFilters().isEmpty();
  }

  /**
   * Estimate the number of impalad nodes that this scan node will execute on (which is
   * ultimately determined by the scheduling done by the backend's Scheduler).
   * As of now, scan ranges are scheduled round-robin, since they have no location
   * information. .
   */
  protected void computeNumNodes(Analyzer analyzer) {
    ExecutorMembershipSnapshot cluster = ExecutorMembershipSnapshot.getCluster();
    final int maxInstancesPerNode = getMaxInstancesPerNode(analyzer);
    final int maxPossibleInstances =
        analyzer.numExecutorsForPlanning() * maxInstancesPerNode;
    int totalNodes = 0;
    int totalInstances = 0;
    int numRemoteRanges = splits_.size();

    // The remote ranges are round-robined across all the impalads.
    int numRemoteNodes = Math.min(numRemoteRanges, analyzer.numExecutorsForPlanning());
    // The remote assignments may overlap, but we don't know by how much
    // so conservatively assume no overlap.
    totalNodes = Math.min(numRemoteNodes, analyzer.numExecutorsForPlanning());

    totalInstances = Math.min(numRemoteRanges, totalNodes * maxInstancesPerNode);

    numNodes_ = Math.max(totalNodes, 1);
    numInstances_ = Math.max(totalInstances, 1);
  }

  /**
   * Chooses native or JNI scan from PAIMON_SCAN_TYPE. JNI forces the JNI reader. AUTO
   * and NATIVE use the native reader when {@link PaimonScanRouter} accepts the table.
   */
  protected void choosePaimonTableScanType(Analyzer analyzer) {
    useNativeScan_ = false;
    nativeScanFallbackReason_ = null;
    if (table_ instanceof FePaimonMetaSupport) {
      // 'ro' is a data view: allow the native/router path. Other metadata tables and
      // binlog stay on JNI.
      if (table_ instanceof PaimonMetaTable
          && ((PaimonMetaTable) table_).isReadOptimized()) {
        // Fall through to PAIMON_SCAN_TYPE / router selection.
      } else if (table_ instanceof PaimonMetaTable
          && ((PaimonMetaTable) table_).isBinlog()) {
        useJniScan("binlog metadata table");
        return;
      } else {
        nativeScanFallbackReason_ = "metadata table";
        return;
      }
    }
    TPaimonScanTypeMode mode = analyzer.getQueryOptions().getPaimon_scan_type();
    if (mode == null) mode = TPaimonScanTypeMode.AUTO;
    // Hard override. Do not evaluate table gates.
    if (mode == TPaimonScanTypeMode.JNI) {
      useJniScan(PaimonScanRouter.JNI_OVERRIDE_REASON);
      return;
    }
    // paimon-cpp doesn't support incremental reads.
    if (table_ instanceof FePaimonIncrementalSupport) {
      useJniScan("incremental read");
      return;
    }
    if (needsFileMetadataVirtualColumns()) {
      useJniScan("file metadata virtual columns");
      return;
    }
    // Non-main branches may produce fallback-branch splits that native cannot open.
    if (table_ instanceof FePaimonBranchSupport) {
      useJniScan("branch table");
      return;
    }
    // Time travel on a branch table keeps FePaimonBranchSupport on the wrapped base
    // only when unwrapped; the scan table is PaimonTimeTravelTable. Detect via
    // getBase() when present.
    if (table_ instanceof PaimonTimeTravelTable) {
      FePaimonTable travelBase = ((PaimonTimeTravelTable) table_).getBase();
      if (travelBase instanceof FePaimonBranchSupport) {
        useJniScan("branch table");
        return;
      }
    }
    String probeReason = probeNativeCapability();
    if (probeReason != null) {
      useJniScan(probeReason);
      return;
    }
    useNativeScan_ = true;
  }

  /** Records a JNI decision and the reason EXPLAIN prints. */
  private void useJniScan(String reason) {
    nativeScanFallbackReason_ = reason;
    LOG.info("Paimon scan of {} uses the JNI reader: {}", table_.getFullName(), reason);
  }

  /**
   * True when the scan projects INPUT__FILE__NAME, FILE__POSITION,
   * PARTITION__VALUE__SERIALIZED or BUCKET_ID, which only the JNI path fills today.
   */
  private boolean needsFileMetadataVirtualColumns() {
    for (SlotDescriptor sd : desc_.getSlots()) {
      if (!sd.isVirtualColumn()) continue;
      switch (sd.getVirtualColumnType()) {
        case INPUT_FILE_NAME:
        case FILE_POSITION:
        case PARTITION_VALUE_SERIALIZED:
        case BUCKET_ID:
          return true;
        default:
          break;
      }
    }
    return false;
  }

  private static boolean hasMapWithNullableKey(DataType type) {
    if (type instanceof MapType) {
      MapType mapType = (MapType) type;
      return mapType.getKeyType().isNullable()
          || hasMapWithNullableKey(mapType.getKeyType())
          || hasMapWithNullableKey(mapType.getValueType());
    }
    if (type instanceof ArrayType) {
      return hasMapWithNullableKey(((ArrayType) type).getElementType());
    }
    if (type instanceof RowType) {
      return ((RowType) type).getFields().stream()
          .anyMatch(f -> hasMapWithNullableKey(f.type()));
    }
    return false;
  }

  /**
   * Returns null when the table and splits are eligible for paimon-cpp, otherwise a
   * short reason for EXPLAIN. Split kind is checked first. Table gates (bucket, types,
   * format, filesystem) live in {@link PaimonScanRouter}.
   */
  private String probeNativeCapability() {
    if (paimonSplits_ == null || paimonSplits_.isEmpty()) return "no splits";
    if (!(paimonApiTable_ instanceof DataTable)) return "not a DataTable";
    if (!paimonSplits_.stream().allMatch(PaimonSplit::isNativeReadable)) {
      return "contains non-data splits";
    }
    if (paimonSplits_.stream().anyMatch(PaimonSplit::hasFallbackDataSplit)) {
      return "contains fallback data splits";
    }
    String routerReason = PaimonScanRouter.nativeFallbackReason(
        (DataTable) paimonApiTable_, paimonSplits_);
    if (routerReason != null) return routerReason;
    // paimon-cpp rejects the whole table schema if it has a map with nullable keys,
    // since Arrow map keys can't be null.
    if (hasMapWithNullableKey(paimonApiTable_.rowType())) {
      return "map with nullable key";
    }
    return null;
  }

  /**
   * Applies allow-listed PAIMON_SCAN_OPTIONS overrides via table.copy so both JNI
   * serialization and native table_options see the same values.
   */
  private void applyPaimonScanOptions(Analyzer analyzer) throws AnalysisException {
    String raw = analyzer.getQueryOptions().getPaimon_scan_options();
    Map<String, String> overrides = PaimonScanOptions.parse(raw);
    if (overrides.isEmpty()) return;
    paimonApiTable_ = paimonApiTable_.copy(overrides);
    scanOptionsExplain_ = overrides;
  }

  /**
   * Fills schema JSON, table options and snapshot id used by the paimon-cpp reader.
   */
  private void populateNativeScanSetting(
      DataTable dataTable, TPaimonNativeScanSetting setting) {
    if (dataTable instanceof FileStoreTable) {
      TableSchema schema = ((FileStoreTable) dataTable).schema();
      setting.setTable_schema_json(JsonSerdeUtil.toJson(schema));
    }
    Map<String, String> options = dataTable.options();
    if (options != null && !options.isEmpty()) {
      setting.setTable_options(options);
    }
    Long snapshotId = table_ instanceof FePaimonSnapshotSupport ?
        Long.valueOf(((FePaimonSnapshotSupport) table_).snapshotId()) :
        dataTable.snapshotManager().latestSnapshotId();
    if (snapshotId == null) {
      snapshotId = snapshotIdFromSplits();
    }
    if (snapshotId != null) {
      setting.setSnapshot_id(snapshotId);
    }
  }

  /**
   * Snapshot id taken from the first data split. Used when the table has no latest
   * snapshot, for example an empty table that still produced splits.
   */
  private Long snapshotIdFromSplits() {
    if (paimonSplits_ == null) return null;
    for (PaimonSplit paimonSplit : paimonSplits_) {
      for (Split split : paimonSplit.getSplit()) {
        Split inner = split;
        if (split instanceof IndexedSplit) inner = ((IndexedSplit) split).dataSplit();
        if (inner instanceof DataSplit) {
          return ((DataSplit) inner).snapshotId();
        }
      }
    }
    return null;
  }

  @Override
  public void computeNodeResourceProfile(TQueryOptions queryOptions) {
    long memSize;
    if (countStarSlot_ != null || hasMinMaxMetadata()) {
      // Stats optimization returns one row; no column batches are materialized.
      memSize = 1024L;
    } else {
      // current batch size is from query options, so estimated bytes
      // is calculated as BATCH_SIZE * average row size * 2
      long batchSize = getRowBatchSize(queryOptions);
      long avgRowBytes = Math.max(0L, (long) Math.ceil(getAvgRowSize()));
      memSize = Math.max(0L, batchSize * avgRowBytes * 2);
    }
    nodeResourceProfile_ =
        new ResourceProfileBuilder().setMemEstimateBytes(memSize).build();
  }

  @Override
  protected void toThrift(TPlanNode msg, ThriftSerializationCtx serialCtx) {
    toThrift(msg);
  }

  @Override
  protected void toThrift(TPlanNode node) {
    node.node_type = TPlanNodeType.PAIMON_SCAN_NODE;
    org.apache.impala.thrift.TPaimonScanNode tPaimonScanNode = new TPaimonScanNode(
        desc_.getId().asInt(),
        useNativeScan_ ? TPaimonScanType.PAIMON_SCAN_NATIVE :
            TPaimonScanType.PAIMON_SCAN_JNI,
        table_.getFullName());
    if (!useNativeScan_) {
      // setup JNI related scan settings.
      TPaimonJNIScanSetting tPaimonJNIScanSetting = new TPaimonJNIScanSetting(
          ByteBuffer.wrap(SerializationUtils.serialize(paimonApiTable_)));
      byte[] readFiltersBytes = PaimonJniReadFilter.serialize(getEffectiveReadFilters());
      if (readFiltersBytes != null) {
        tPaimonJNIScanSetting.setPaimon_read_filters(ByteBuffer.wrap(readFiltersBytes));
      }
      tPaimonScanNode.setJni_scan_setting(tPaimonJNIScanSetting);
    } else {
      // setup native related scan settings.
      Preconditions.checkArgument(paimonApiTable_ instanceof DataTable);
      DataTable dataTable = (DataTable) paimonApiTable_;
      TPaimonNativeScanSetting tPaimonNativeScanSetting =
          new TPaimonNativeScanSetting(dataTable.location().toString());
      populateNativeScanSetting(dataTable, tPaimonNativeScanSetting);
      TPaimonPredicate predicate =
          PaimonPredicateToThrift.convert(extractedPredicates_.getPushedPredicates());
      if (predicate != null) {
        tPaimonNativeScanSetting.setPredicate(predicate);
      }
      tPaimonScanNode.setNative_scan_setting(tPaimonNativeScanSetting);
    }
    Preconditions.checkState(
        (optimizedAggSmap_ == null)
            == (countStarSlot_ == null && minMaxSlots_.isEmpty()));
    if (countStarSlot_ != null) {
      // CountReader path is native-only; metadata count works for both.
      Preconditions.checkState(useNativeScan_ || countStarMetadata_);
      tPaimonScanNode.setCount_star_slot_offset(countStarSlot_.getByteOffset());
      if (countStarMetadata_) tPaimonScanNode.setCount_star_metadata(true);
    }
    if (!minMaxSlots_.isEmpty()) {
      Preconditions.checkState(minMaxSlots_.size() == minMaxValues_.size());
      List<Integer> offsets = Lists.newArrayListWithCapacity(minMaxSlots_.size());
      for (SlotDescriptor sd : minMaxSlots_) offsets.add(sd.getByteOffset());
      tPaimonScanNode.setMinmax_slot_offsets(offsets);
      tPaimonScanNode.setMinmax_values(minMaxValues_);
    }
    if (limitPushed_) {
      tPaimonScanNode.setPushed_limit((int) pushedLimit_);
    }
    if (pushedTopN_ != null) {
      tPaimonScanNode.setTopn_pushed(true);
      tPaimonScanNode.setTopn(getPushedTopNThrift());
    }
    if (PaimonUtil.isFixedBucket(paimonApiTable_)) {
      List<Integer> bucketKeyIndexes =
          PaimonUtil.getBucketKeyFieldIndexes(paimonApiTable_);
      if (!bucketKeyIndexes.isEmpty()) {
        tPaimonScanNode.setFixed_bucket_count(
            CoreOptions.fromMap(paimonApiTable_.options()).bucket());
        tPaimonScanNode.setBucket_key_field_indexes(bucketKeyIndexes);
        tPaimonScanNode.setPaimon_table_obj_for_bucket_rf(
            ByteBuffer.wrap(SerializationUtils.serialize(paimonApiTable_)));
      }
    }
    node.paimon_table_scan_node = tPaimonScanNode;
  }

  @Override
  public void computeProcessingCost(TQueryOptions queryOptions) {
    processingCost_ = computeScanProcessingCost(queryOptions);
  }

  @Override
  protected String getNodeExplainString(
      String prefix, String detailPrefix, TExplainLevel detailLevel) {
    StringBuilder result = new StringBuilder();

    String aliasStr = desc_.hasExplicitAlias() ? " " + desc_.getAlias() : "";
    result.append(String.format("%s%s:%s [%s%s]\n", prefix, id_.toString(), displayName_,
        table_.getFullName(), aliasStr));

    switch (detailLevel) {
      case MINIMAL: {
        break;
      }
      case STANDARD: // Fallthrough intended.
      case EXTENDED: // Fallthrough intended.
      case VERBOSE: {
        if (useNativeScan_) {
          result.append(detailPrefix + "scan type: native\n");
        } else if (nativeScanFallbackReason_ != null) {
          result.append(detailPrefix + "scan type: jni (" + nativeScanFallbackReason_
              + ")\n");
        } else {
          result.append(detailPrefix + "scan type: jni\n");
        }
        if (countStarSlot_ != null) {
          result.append(detailPrefix + "count(*) optimization: enabled ("
              + (countStarMetadata_ ? "metadata" : "count reader") + ")\n");
        }
        if (!minMaxExplain_.isEmpty()) {
          result.append(detailPrefix + "paimon min/max metadata: "
              + String.join(", ", minMaxExplain_) + "\n");
        }
        if (limitPushed_) {
          result.append(detailPrefix + "paimon limit pushdown: " + pushedLimit_ + "\n");
        }
        if (topNExplain_ != null) {
          result.append(detailPrefix + "paimon topn pushdown: " + topNExplain_ + "\n");
        }
        if (scanOptionsExplain_ != null && !scanOptionsExplain_.isEmpty()) {
          result.append(detailPrefix + "paimon scan options: "
              + scanOptionsExplain_.entrySet().stream()
                    .map(e -> e.getKey() + "=" + e.getValue())
                    .collect(Collectors.joining(";"))
              + "\n");
        }
        if (table_ instanceof FePaimonBranchSupport) {
          result.append(detailPrefix + "branch: "
              + ((FePaimonBranchSupport) table_).getBranchName() + "\n");
        } else if (table_ instanceof PaimonTimeTravelTable) {
          FePaimonTable travelBase = ((PaimonTimeTravelTable) table_).getBase();
          if (travelBase instanceof FePaimonBranchSupport) {
            result.append(detailPrefix + "branch: "
                + ((FePaimonBranchSupport) travelBase).getBranchName() + "\n");
          }
        }
        if (table_ instanceof FePaimonSnapshotSupport) {
          result.append(detailPrefix + "snapshot id: "
              + ((FePaimonSnapshotSupport) table_).snapshotId() + "\n");
          if (table_ instanceof PaimonTimeTravelTable) {
            String tag = ((PaimonTimeTravelTable) table_).getTagName();
            if (tag != null) {
              result.append(detailPrefix + "tag: " + tag + "\n");
            }
          }
        }
        if (table_ instanceof FePaimonIncrementalSupport) {
          FePaimonIncrementalSupport incrementalTable =
              (FePaimonIncrementalSupport) table_;
          result.append(String.format("%sincremental snapshots: %d..%d\n", detailPrefix,
              incrementalTable.startSnapshotId(), incrementalTable.endSnapshotId()));
        }
        if (!conjuncts_.isEmpty()) {
          result.append(detailPrefix
              + "predicates: " + Expr.getExplainString(conjuncts_, detailLevel) + "\n");
        }
        if (!extractedPredicates_.getPushedPredicates().isEmpty()) {
          result.append(detailPrefix + "paimon predicates: "
              + Expr.getExplainString(extractedPredicates_.getPushedExprs(), detailLevel)
              + "\n");
        }
        if (!extractedPredicates_.getPartitionPredicates().isEmpty()) {
          result.append(detailPrefix + "paimon partition predicates: "
              + Expr.getExplainString(
                  extractedPredicates_.getPartitionExprs(), detailLevel)
              + "\n");
        }
        if (!runtimeFilters_.isEmpty()) {
          result.append(detailPrefix + "runtime filters: ");
          result.append(getRuntimeFilterExplainString(false, detailLevel));
        }
        break;
      }
    }
    return result.toString();
  }

  @Override
  protected String debugString() {
    MoreObjects.ToStringHelper helper = MoreObjects.toStringHelper(this);
    helper.addValue(super.debugString());
    helper.addValue("paimonTable=" + table_.getFullName());
    return helper.toString();
  }
}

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

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.InsertStmt;
import org.apache.impala.analysis.paimon.PaimonInsertOverwriteSpecs;
import org.apache.impala.analysis.NullLiteral;
import org.apache.impala.analysis.NumericLiteral;
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.SlotRef;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.analysis.TupleId;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonOverwriteSpec;
import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.thrift.TPaimonCrossPartitionInsertMode;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.catalog.paimon.PaimonImpalaTypeUtils;
import org.apache.paimon.crosspartition.IndexBootstrap;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;

import com.google.common.base.Predicates;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;

/**
 * Spark-aligned union of {@code IndexBootstrap} KEY_PART rows with INSERT input rows
 * before the trimmed-PK exchange for {@code PAIMON_CROSS_PARTITION_INSERT_MODE=
 * DISTRIBUTED}.
 */
public final class PaimonCrossPartitionInsertPlanner {
  /** Hidden TINYINT on the bootstrap union tuple: 0 = ROW, 1 = KEY_PART. */
  public static final String RECORD_KIND_SLOT_LABEL = "__paimon_cp_record_kind";
  /** Hidden INT filled by {@link PaimonGlobalIndexAssignNode} for shuffle stage 2. */
  public static final String ASSIGNED_BUCKET_SLOT_LABEL = "__paimon_assigned_bucket";
  /** Hidden TINYINT Paimon row kind for DISTRIBUTED sink Arrow _VALUE_KIND. */
  public static final String VALUE_KIND_SLOT_LABEL = "__paimon_value_kind";
  private static final byte RECORD_KIND_ROW = 0;
  private static final byte RECORD_KIND_KEY_PART = 1;

  private PaimonCrossPartitionInsertPlanner() {}

  /**
   * True when DISTRIBUTED mode should use the cross-partition KEY_DYNAMIC DML plan
   * (trimmed-PK shuffle; INDEX bootstrap union is INSERT-only).
   */
  public static boolean usesDistributedCrossPartitionDmlPlan(InsertStmt insertStmt,
      TQueryOptions options) {
    if (!(insertStmt.getTargetTable() instanceof FePaimonTable)) return false;
    FileStoreTable table = PaimonWriteUtil.getFileStoreTable(
        (FePaimonTable) insertStmt.getTargetTable());
    TPaimonCrossPartitionInsertMode mode =
        PaimonWriteUtil.getCrossPartitionInsertMode(options);
    return PaimonWriteUtil.usesDistributedCrossPartitionInsert(table, mode);
  }

  public static boolean needsBootstrapUnion(InsertStmt insertStmt, TQueryOptions options) {
    // INSERT-only: scoped/whole-table OVERWRITE must not union KEY_PART bootstrap rows.
    return usesDistributedCrossPartitionDmlPlan(insertStmt, options)
        && !insertStmt.isOverwrite();
  }

  /**
   * True when the distributed assign + partition/bucket shuffle path is required
   * (INSERT bootstrap union, or whole-table INSERT OVERWRITE without KEY_PART rows).
   */
  public static boolean needsDistributedCrossPartitionAssignPlan(InsertStmt insertStmt,
      TQueryOptions options) {
    return usesDistributedCrossPartitionDmlPlan(insertStmt, options);
  }

  /**
   * DISTRIBUTED OVERWRITE without INDEX bootstrap KEY_PART: widen the insert row with
   * metadata slots via a single-branch union.
   */
  public static void wrapDistributedOverwriteMetadataIfNeeded(PlannerContext ctx,
      Analyzer analyzer, PlanFragment fragment, InsertStmt insertStmt,
      List<PlanFragment> allFragments) throws ImpalaException {
    if (!needsDistributedCrossPartitionAssignPlan(insertStmt, analyzer.getQueryOptions())) {
      return;
    }
    if (needsBootstrapUnion(insertStmt, analyzer.getQueryOptions())) return;
    if (!insertStmt.isOverwrite()) return;

    PlanNode inputRoot = fragment.getPlanRoot();
    Preconditions.checkNotNull(inputRoot);
    Preconditions.checkState(inputRoot.getTupleIds().size() == 1,
        "distributed cross-partition overwrite expects one output tuple");
    TupleId rowTupleId = inputRoot.getTupleIds().get(0);
    TupleDescriptor rowTuple = analyzer.getDescTbl().getTupleDesc(rowTupleId);
    if (rowTuple.hasMemLayout()) rowTuple.resetHasMemoryLayout();
    ensurePaimonDistributedInsertDataSlots(insertStmt, analyzer, rowTuple);
    addCrossPartitionMetadataSlots(analyzer, rowTuple);
    rowTuple.computeMemLayout();
    List<Expr> rowMetadataSuffix = buildRowBranchMetadataSuffix(analyzer, rowTuple);
    int rowNumSlots = rowTuple.getSlots().size();
    padConstUnionExprListsForTuple(analyzer, allFragments, rowTupleId, rowNumSlots,
        rowMetadataSuffix);
    padConstUnionExprListsOnSubtree(
        inputRoot, rowTupleId, rowNumSlots, rowMetadataSuffix, analyzer);

    List<Expr> rowBranchExprs = buildRowBranchExprs(insertStmt, analyzer, rowTuple);
    List<Expr> unionResultExprs = new ArrayList<>();
    for (SlotDescriptor slot : rowTuple.getSlots()) {
      SlotRef slotRef = new SlotRef(slot);
      slotRef.analyze(analyzer);
      unionResultExprs.add(slotRef);
    }
    UnionNode unionNode = new UnionNode(
        ctx.getNextNodeId(), rowTupleId, unionResultExprs, false);
    unionNode.addChild(inputRoot, rowBranchExprs);
    unionNode.init(analyzer);
    unionNode.setDisableCodegen(true);
    fragment.setPlanRoot(unionNode);
  }

  /**
   * Replaces the fragment root with UNION ALL(input ROW branch, index bootstrap KEY_PART).
   */
  public static void wrapBootstrapUnionIfNeeded(PlannerContext ctx, Analyzer analyzer,
      PlanFragment fragment, InsertStmt insertStmt, List<PlanFragment> allFragments)
      throws ImpalaException {
    if (!needsBootstrapUnion(insertStmt, analyzer.getQueryOptions())) return;

    FePaimonTable feTable =
        (FePaimonTable) Preconditions.checkNotNull(insertStmt.getTargetTable());
    FileStoreTable paimonTable = PaimonWriteUtil.getFileStoreTable(feTable);
    PlanNode inputRoot = fragment.getPlanRoot();
    Preconditions.checkNotNull(inputRoot);
    Preconditions.checkState(inputRoot.getTupleIds().size() == 1,
        "distributed cross-partition insert expects one output tuple");
    TupleId unionTupleId = inputRoot.getTupleIds().get(0);
    TupleDescriptor unionTuple = analyzer.getDescTbl().getTupleDesc(unionTupleId);
    if (unionTuple.hasMemLayout()) unionTuple.resetHasMemoryLayout();
    addCrossPartitionMetadataSlots(analyzer, unionTuple);
    unionTuple.computeMemLayout();
    List<Expr> rowMetadataSuffix = buildRowBranchMetadataSuffix(analyzer, unionTuple);
    int unionNumSlots = unionTuple.getSlots().size();
    padConstUnionExprListsForTuple(analyzer, allFragments, unionTupleId, unionNumSlots,
        rowMetadataSuffix);
    padConstUnionExprListsOnSubtree(
        inputRoot, unionTupleId, unionNumSlots, rowMetadataSuffix, analyzer);

    TupleDescriptor bootstrapTuple = createBootstrapTuple(analyzer, paimonTable);
    TupleId bootstrapTupleId = bootstrapTuple.getId();

    List<Expr> rowBranchExprs = buildRowBranchExprs(insertStmt, analyzer, unionTuple);
    List<Expr> keyPartExprs = buildKeyPartBranchExprs(
        analyzer, bootstrapTuple, unionTuple, insertStmt, paimonTable);

    SlotDescriptor bootstrapBucketSlot =
        findCrossPartitionAssignedBucketSlot(bootstrapTuple);
    PaimonIndexBootstrapScanNode bootstrapNode = new PaimonIndexBootstrapScanNode(
        ctx.getNextNodeId(), bootstrapTupleId, feTable, bootstrapTuple,
        bootstrapBucketSlot.getId());
    bootstrapNode.init(analyzer);

    List<Expr> unionResultExprs = new ArrayList<>();
    for (SlotDescriptor slot : unionTuple.getSlots()) {
      SlotRef slotRef = new SlotRef(slot);
      slotRef.analyze(analyzer);
      unionResultExprs.add(slotRef);
    }
    UnionNode unionNode = new UnionNode(
        ctx.getNextNodeId(), unionTupleId, unionResultExprs, false);
    unionNode.addChild(inputRoot, rowBranchExprs);
    unionNode.addChild(bootstrapNode, keyPartExprs);
    unionNode.init(analyzer);
    unionNode.setDisableCodegen(true);
    fragment.setPlanRoot(unionNode);
  }

  /**
   * Wraps the trimmed-PK exchange consumer with {@link PaimonGlobalIndexAssignNode}.
   */
  public static void wrapGlobalIndexAssignIfNeeded(PlannerContext ctx, Analyzer analyzer,
      PlanFragment fragment, InsertStmt insertStmt) throws ImpalaException {
    if (!needsDistributedCrossPartitionAssignPlan(insertStmt,
        analyzer.getQueryOptions())) {
      return;
    }

    PlanNode root = fragment.getPlanRoot();
    Preconditions.checkNotNull(root);
    Preconditions.checkState(root.getTupleIds().size() == 1,
        "distributed cross-partition insert expects one output tuple");
    TupleDescriptor tupleDesc =
        analyzer.getDescTbl().getTupleDesc(root.getTupleIds().get(0));
    SlotDescriptor recordKindSlot =
        PaimonGlobalIndexAssignNode.findCrossPartitionRecordKindSlot(tupleDesc);
    Preconditions.checkNotNull(recordKindSlot, "missing %s slot", RECORD_KIND_SLOT_LABEL);
    SlotDescriptor assignedBucketSlot = findCrossPartitionAssignedBucketSlot(tupleDesc);
    Preconditions.checkNotNull(assignedBucketSlot, "missing %s slot",
        ASSIGNED_BUCKET_SLOT_LABEL);
    SlotDescriptor valueKindSlot = findCrossPartitionValueKindSlot(tupleDesc);
    Preconditions.checkNotNull(valueKindSlot, "missing %s slot", VALUE_KIND_SLOT_LABEL);

    FePaimonTable feTable =
        (FePaimonTable) Preconditions.checkNotNull(insertStmt.getTargetTable());
    PaimonGlobalIndexAssignNode assignNode = new PaimonGlobalIndexAssignNode(
        ctx.getNextNodeId(), root, feTable, insertStmt, tupleDesc,
        recordKindSlot.getId(), assignedBucketSlot.getId(), valueKindSlot.getId());
    assignNode.init(analyzer);
    fragment.setPlanRoot(assignNode);
  }

  /**
   * Adds Spark shuffle stage 2 ({@code hash(partition, assigned bucket)}) after assigner.
   */
  /**
   * Re-pads constant UNION operands after DML exchanges so VALUES rows match the final
   * insert tuple (with cross-partition metadata slots).
   */
  public static void finalizeCrossPartitionConstUnions(Analyzer analyzer,
      List<PlanFragment> fragments, PlanFragment rootFragment, InsertStmt insertStmt)
      throws ImpalaException {
    if (!needsDistributedCrossPartitionAssignPlan(insertStmt,
        analyzer.getQueryOptions())) {
      return;
    }
    PlanNode root = rootFragment.getPlanRoot();
    Preconditions.checkState(root.getTupleIds().size() == 1);
    TupleDescriptor sinkRowTuple =
        analyzer.getDescTbl().getTupleDesc(root.getTupleIds().get(0));
    int sinkNumSlots = sinkRowTuple.getSlots().size();
    List<Expr> sinkSuffix = buildRowBranchMetadataSuffix(analyzer, sinkRowTuple);

    List<UnionNode> unions = new ArrayList<>();
    for (PlanFragment fragment : fragments) {
      fragment.collectPlanNodes(Predicates.instanceOf(UnionNode.class), unions);
    }
    for (UnionNode union : unions) {
      if (union.getConstExprLists().isEmpty()) continue;
      TupleDescriptor tuple =
          analyzer.getDescTbl().getTupleDesc(union.getTupleIds().get(0));
      if (PaimonGlobalIndexAssignNode.findCrossPartitionRecordKindSlot(tuple) == null) {
        if (tuple.getSlots().size() + 3 != sinkNumSlots) continue;
        if (tuple.hasMemLayout()) tuple.resetHasMemoryLayout();
        addCrossPartitionMetadataSlots(analyzer, tuple);
        tuple.computeMemLayout();
      }
      if (tuple.hasMemLayout()) tuple.resetHasMemoryLayout();
      alignConstUnionDataSlotsToInsert(insertStmt, tuple);
      tuple.computeMemLayout();
      List<Expr> suffix = buildRowBranchMetadataSuffix(analyzer, tuple);
      padMatchingConstUnions(Lists.newArrayList(union), union.getTupleIds().get(0),
          tuple.getSlots().size(), suffix, analyzer);
    }
    padConstUnionExprListsForTuple(analyzer, fragments, root.getTupleIds().get(0),
        sinkNumSlots, sinkSuffix);
    padConstUnionExprListsOnSubtree(root, root.getTupleIds().get(0), sinkNumSlots,
        sinkSuffix, analyzer);
  }

  public static PlanFragment wrapPartitionBucketExchangeIfNeeded(PlannerContext ctx,
      DistributedPlanner distributedPlanner, Analyzer analyzer, PlanFragment fragment,
      InsertStmt insertStmt, List<PlanFragment> fragments) throws ImpalaException {
    if (!needsDistributedCrossPartitionAssignPlan(insertStmt,
        analyzer.getQueryOptions())) {
      return fragment;
    }

    TupleDescriptor tupleDesc =
        analyzer.getDescTbl().getTupleDesc(fragment.getPlanRoot().getTupleIds().get(0));
    List<Expr> shuffleExprs = PaimonWriteUtil.getPartitionAndAssignedBucketShuffleExprs(
        insertStmt, analyzer, tupleDesc);
    return distributedPlanner.createDmlFragment(
        fragment, insertStmt, analyzer, fragments, shuffleExprs, true);
  }

  private static TupleDescriptor createBootstrapTuple(
      Analyzer analyzer, FileStoreTable paimonTable) {
    TupleDescriptor tupleDesc =
        analyzer.getDescTbl().createTupleDescriptor("paimon_cp_bootstrap");
    tupleDesc.setIsMaterialized(true);
    RowType bootstrapType = IndexBootstrap.bootstrapType(paimonTable.schema());
    for (DataField field : bootstrapType.getFields()) {
      if (IndexBootstrap.BUCKET_FIELD.equals(field.name())) continue;
      SlotDescriptor slot = analyzer.addSlotDescriptor(tupleDesc);
      slot.setType(PaimonImpalaTypeUtils.toImpalaType(field.type()));
      slot.setLabel(field.name());
      slot.setIsMaterialized(true);
    }
    addCrossPartitionMetadataSlots(analyzer, tupleDesc);
    tupleDesc.computeMemLayout();
    return tupleDesc;
  }

  /**
   * Ensures the insert row tuple has a data slot per Paimon sink column (e.g. static
   * PARTITION literals not present on the scan tuple).
   */
  private static void ensurePaimonDistributedInsertDataSlots(InsertStmt insertStmt,
      Analyzer analyzer, TupleDescriptor tuple) {
    FeTable table = insertStmt.getTargetTable();
    int expected = table.getNonClusteringColumns().size()
        + insertStmt.getPartitionKeyExprs().size();
    if (listDataSlots(tuple).size() >= expected) return;
    Set<String> present = new HashSet<>();
    for (SlotDescriptor slot : listDataSlots(tuple)) {
      if (slot.getLabel() != null) present.add(slot.getLabel().toLowerCase());
    }
    for (Column col : table.getNonClusteringColumns()) {
      ensureColumnSlot(analyzer, tuple, col, present);
    }
    for (Column col : table.getClusteringColumns()) {
      ensureColumnSlot(analyzer, tuple, col, present);
    }
  }

  private static void ensureColumnSlot(Analyzer analyzer, TupleDescriptor tuple,
      Column col, Set<String> present) {
    String name = col.getName().toLowerCase();
    if (present.contains(name)) return;
    SlotDescriptor slot = analyzer.addSlotDescriptor(tuple);
    slot.setLabel(col.getName());
    slot.setType(col.getType());
    slot.setIsMaterialized(true);
    present.add(name);
  }

  private static void addCrossPartitionMetadataSlots(
      Analyzer analyzer, TupleDescriptor tupleDesc) {
    SlotDescriptor recordKindSlot = analyzer.addSlotDescriptor(tupleDesc);
    recordKindSlot.setLabel(RECORD_KIND_SLOT_LABEL);
    recordKindSlot.setType(Type.TINYINT);
    recordKindSlot.setIsMaterialized(true);
    SlotDescriptor bucketSlot = analyzer.addSlotDescriptor(tupleDesc);
    bucketSlot.setLabel(ASSIGNED_BUCKET_SLOT_LABEL);
    bucketSlot.setType(Type.INT);
    bucketSlot.setIsMaterialized(true);
    SlotDescriptor valueKindSlot = analyzer.addSlotDescriptor(tupleDesc);
    valueKindSlot.setLabel(VALUE_KIND_SLOT_LABEL);
    valueKindSlot.setType(Type.TINYINT);
    valueKindSlot.setIsMaterialized(true);
  }

  public static SlotDescriptor findCrossPartitionAssignedBucketSlot(
      TupleDescriptor tupleDesc) {
    for (SlotDescriptor slot : tupleDesc.getSlots()) {
      if (ASSIGNED_BUCKET_SLOT_LABEL.equals(slot.getLabel())) return slot;
    }
    return null;
  }

  public static SlotDescriptor findCrossPartitionValueKindSlot(TupleDescriptor tupleDesc) {
    for (SlotDescriptor slot : tupleDesc.getSlots()) {
      if (VALUE_KIND_SLOT_LABEL.equals(slot.getLabel())) return slot;
    }
    return null;
  }

  /** Maps Paimon row fields to insert/bootstrap tuple slots (excludes metadata). */
  public static List<Integer> buildPaimonRowDataColumnSlotIds(FileStoreTable paimonTable,
      TupleDescriptor tupleDesc) {
    List<SlotDescriptor> dataSlots = new ArrayList<>();
    for (SlotDescriptor slot : tupleDesc.getSlots()) {
      if (isCrossPartitionMetadataSlot(slot)) continue;
      dataSlots.add(slot);
    }
    List<org.apache.paimon.types.DataField> fields = paimonTable.rowType().getFields();
    List<Integer> slotIds = new ArrayList<>();
    for (int f = 0; f < fields.size(); ++f) {
      String name = fields.get(f).name().toLowerCase();
      SlotDescriptor match = null;
      for (SlotDescriptor slot : dataSlots) {
        org.apache.impala.catalog.Column col = slot.getColumn();
        if (col != null && col.getName().equalsIgnoreCase(name)) {
          match = slot;
          break;
        }
        if (slot.getLabel() != null && slot.getLabel().equalsIgnoreCase(name)) {
          match = slot;
          break;
        }
      }
      if (match == null && dataSlots.size() == fields.size()) {
        match = dataSlots.get(f);
      }
      Preconditions.checkNotNull(match, "missing row slot for Paimon field %s", name);
      slotIds.add(match.getId().asInt());
    }
    return slotIds;
  }

  /**
   * Maps {@link IndexBootstrap} row fields (except {@code _BUCKET}) to bootstrap tuple
   * slots for {@link PaimonIndexBootstrapScanNode}.
   */
  public static List<Integer> buildBootstrapScanDataColumnSlotIds(
      FileStoreTable paimonTable, TupleDescriptor tupleDesc) {
    RowType bootstrapType = IndexBootstrap.bootstrapType(paimonTable.schema());
    List<Integer> slotIds = new ArrayList<>();
    for (DataField field : bootstrapType.getFields()) {
      if (IndexBootstrap.BUCKET_FIELD.equals(field.name())) continue;
      SlotDescriptor match = findDataSlotByName(tupleDesc, field.name());
      Preconditions.checkNotNull(match, "missing bootstrap scan slot for %s",
          field.name());
      slotIds.add(match.getId().asInt());
    }
    return slotIds;
  }

  private static SlotDescriptor findDataSlotByName(
      TupleDescriptor tupleDesc, String fieldName) {
    for (SlotDescriptor slot : tupleDesc.getSlots()) {
      if (isCrossPartitionMetadataSlot(slot)) continue;
      if (slot.getLabel() != null && slot.getLabel().equalsIgnoreCase(fieldName)) {
        return slot;
      }
    }
    return null;
  }

  private static boolean isCrossPartitionMetadataSlot(SlotDescriptor slot) {
    String label = slot.getLabel();
    return RECORD_KIND_SLOT_LABEL.equals(label)
        || ASSIGNED_BUCKET_SLOT_LABEL.equals(label)
        || VALUE_KIND_SLOT_LABEL.equals(label);
  }

  private static List<Expr> buildRowBranchMetadataSuffix(Analyzer analyzer,
      TupleDescriptor rowTuple) throws ImpalaException {
    SlotDescriptor recordKindSlot = PaimonGlobalIndexAssignNode
        .findCrossPartitionRecordKindSlot(rowTuple);
    Preconditions.checkNotNull(recordKindSlot);
    SlotDescriptor bucketSlot = findCrossPartitionAssignedBucketSlot(rowTuple);
    SlotDescriptor valueKindSlot = findCrossPartitionValueKindSlot(rowTuple);
    Preconditions.checkNotNull(bucketSlot);
    Preconditions.checkNotNull(valueKindSlot);
    List<Expr> result = new ArrayList<>();
    result.add(recordKindLiteral(analyzer, RECORD_KIND_ROW, recordKindSlot.getType()));
    result.add(NullLiteral.create(bucketSlot.getType()));
    result.add(NullLiteral.create(valueKindSlot.getType()));
    return result;
  }

  /**
   * VALUES unions materialize into tuples whose data slots may still reflect literal
   * types; align them with {@link InsertStmt#getResultExprs()} before coercion.
   */
  private static void alignConstUnionDataSlotsToInsert(InsertStmt insertStmt,
      TupleDescriptor tuple) {
    List<Expr> resultExprs = insertStmt.getResultExprs();
    List<SlotDescriptor> slots = tuple.getSlots();
    for (int i = 0; i < resultExprs.size() && i < slots.size(); ++i) {
      if (isCrossPartitionMetadataSlot(slots.get(i))) break;
      slots.get(i).setType(resultExprs.get(i).getType());
    }
  }

  private static void padConstUnionExprListsForTuple(Analyzer analyzer,
      List<PlanFragment> fragments, TupleId tupleId, int expectedNumSlots,
      List<Expr> suffix) throws ImpalaException {
    List<UnionNode> unions = new ArrayList<>();
    for (PlanFragment fragment : fragments) {
      fragment.collectPlanNodes(Predicates.instanceOf(UnionNode.class), unions);
    }
    padMatchingConstUnions(unions, tupleId, expectedNumSlots, suffix, analyzer);
  }

  private static void padConstUnionExprListsOnSubtree(PlanNode root, TupleId tupleId,
      int expectedNumSlots, List<Expr> suffix, Analyzer analyzer) throws ImpalaException {
    List<UnionNode> unions = new ArrayList<>();
    collectUnionNodesInSubtree(root, unions, new BitSet());
    padMatchingConstUnions(unions, tupleId, expectedNumSlots, suffix, analyzer);
  }

  /**
   * Padded constant-operand unions can disagree with codegen slot types after metadata
   * slots are appended; use the interpreted union path for those nodes.
   */
  private static void padMatchingConstUnions(List<UnionNode> unions, TupleId tupleId,
      int expectedNumSlots, List<Expr> suffix, Analyzer analyzer) throws ImpalaException {
    for (UnionNode union : unions) {
      if (!Iterables.contains(union.getTupleIds(), tupleId)) continue;
      union.padConstExprLists(expectedNumSlots, suffix);
      if (analyzer != null) {
        union.alignConstExprsToSlotTypes(analyzer);
        union.refreshMaterializedConstExprLists(analyzer);
      }
      union.setDisableCodegen(true);
    }
  }

  private static void collectUnionNodesInSubtree(PlanNode root, List<UnionNode> unions,
      BitSet visited) {
    if (root == null) return;
    if (visited.get(root.getId().asInt())) return;
    visited.set(root.getId().asInt());
    if (root instanceof UnionNode) unions.add((UnionNode) root);
    for (PlanNode child : root.getChildren()) {
      collectUnionNodesInSubtree(child, unions, visited);
    }
  }

  private static List<Expr> buildRowBranchExprs(InsertStmt insertStmt, Analyzer analyzer,
      TupleDescriptor rowTuple) throws ImpalaException {
    List<Expr> result = new ArrayList<>();
    FeTable table = insertStmt.getTargetTable();
    List<Expr> resultExprs = insertStmt.getResultExprs();
    int numNonClustering = table.getNonClusteringColumns().size();
    Preconditions.checkState(resultExprs.size() >= numNonClustering);
    for (int i = 0; i < numNonClustering; i++) {
      result.add(resultExprs.get(i).clone());
    }
    for (Expr partitionExpr : insertStmt.getPartitionKeyExprs()) {
      result.add(partitionExpr.clone());
    }
    Preconditions.checkState(listDataSlots(rowTuple).size() == result.size());
    result.addAll(buildRowBranchMetadataSuffix(analyzer, rowTuple));
    return result;
  }

  /**
   * KEY_PART branch aligned with {@link InsertStmt#getResultExprs()}: trimmed PK and
   * partition columns come from the bootstrap scan; other positions are null.
   */
  private static List<Expr> buildKeyPartBranchExprs(Analyzer analyzer,
      TupleDescriptor bootstrapTuple, TupleDescriptor unionTuple, InsertStmt insertStmt,
      FileStoreTable paimonTable) throws ImpalaException {
    Set<String> keyCols = new HashSet<>();
    for (String pk : paimonTable.schema().trimmedPrimaryKeys()) {
      keyCols.add(pk.toLowerCase());
    }
    for (String part : paimonTable.partitionKeys()) {
      keyCols.add(part.toLowerCase());
    }

    List<Expr> resultExprs = insertStmt.getResultExprs();
    List<org.apache.impala.catalog.Column> hiveColumns =
        insertStmt.getTargetTable().getColumnsInHiveOrder();
    Preconditions.checkState(hiveColumns.size() == resultExprs.size());
    List<SlotDescriptor> unionDataSlots = listDataSlots(unionTuple);
    Preconditions.checkState(unionDataSlots.size() >= resultExprs.size());
    List<Expr> result = new ArrayList<>();
    for (int i = 0; i < resultExprs.size(); ++i) {
      Expr resultExpr = resultExprs.get(i);
      String colName = hiveColumns.get(i).getName();
      if (isKeyPartColumn(resultExpr, keyCols, colName)) {
        SlotDescriptor bootSlot = findDataSlotByName(bootstrapTuple, colName);
        Preconditions.checkNotNull(bootSlot, "bootstrap tuple missing %s", colName);
        SlotRef slotRef = new SlotRef(bootSlot);
        slotRef.analyze(analyzer);
        result.add(slotRef);
      } else {
        result.add(NullLiteral.create(unionDataSlots.get(i).getType()));
      }
    }
    SlotDescriptor recordKindSlot = PaimonGlobalIndexAssignNode
        .findCrossPartitionRecordKindSlot(bootstrapTuple);
    Preconditions.checkNotNull(recordKindSlot);
    result.add(recordKindLiteral(analyzer, RECORD_KIND_KEY_PART,
        recordKindSlot.getType()));
    SlotDescriptor bucketSlot = findCrossPartitionAssignedBucketSlot(bootstrapTuple);
    SlotRef bucketRef = new SlotRef(bucketSlot);
    bucketRef.analyze(analyzer);
    result.add(bucketRef);
    SlotDescriptor valueKindSlot = findCrossPartitionValueKindSlot(bootstrapTuple);
    Preconditions.checkNotNull(valueKindSlot);
    result.add(NullLiteral.create(valueKindSlot.getType()));
    return result;
  }

  private static Expr recordKindLiteral(Analyzer analyzer, byte kind, Type type)
      throws ImpalaException {
    Expr literal = new NumericLiteral(Byte.toString(kind), type);
    literal.analyze(analyzer);
    return literal;
  }

  private static List<SlotDescriptor> listDataSlots(TupleDescriptor tupleDesc) {
    List<SlotDescriptor> dataSlots = new ArrayList<>();
    for (SlotDescriptor slot : tupleDesc.getSlots()) {
      if (isCrossPartitionMetadataSlot(slot)) continue;
      dataSlots.add(slot);
    }
    return dataSlots;
  }

  private static boolean isKeyPartColumn(
      Expr resultExpr, Set<String> keyCols, String columnName) {
    if (columnName == null) return false;
    return keyCols.contains(columnName.toLowerCase());
  }
}
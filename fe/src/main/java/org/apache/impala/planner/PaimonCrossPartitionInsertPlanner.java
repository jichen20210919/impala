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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.InsertStmt;
import org.apache.impala.analysis.NullLiteral;
import org.apache.impala.analysis.NumericLiteral;
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.SlotRef;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.analysis.TupleId;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.thrift.TPaimonCrossPartitionInsertMode;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.paimon.table.FileStoreTable;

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

  public static boolean needsBootstrapUnion(InsertStmt insertStmt, TQueryOptions options) {
    if (!(insertStmt.getTargetTable() instanceof FePaimonTable)) return false;
    FileStoreTable table = PaimonWriteUtil.getFileStoreTable(
        (FePaimonTable) insertStmt.getTargetTable());
    TPaimonCrossPartitionInsertMode mode =
        PaimonWriteUtil.getCrossPartitionInsertMode(options);
    return PaimonWriteUtil.usesDistributedCrossPartitionInsert(table, mode);
  }

  /**
   * Replaces the fragment root with UNION ALL(input ROW branch, index bootstrap KEY_PART).
   */
  public static void wrapBootstrapUnionIfNeeded(PlannerContext ctx, Analyzer analyzer,
      PlanFragment fragment, InsertStmt insertStmt) throws ImpalaException {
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

    TupleDescriptor bootstrapTuple = createBootstrapTuple(analyzer, insertStmt);
    TupleId bootstrapTupleId = bootstrapTuple.getId();

    List<Expr> rowBranchExprs = buildRowBranchExprs(insertStmt, analyzer);
    List<Expr> keyPartExprs = buildKeyPartBranchExprs(
        analyzer, bootstrapTuple, insertStmt, paimonTable);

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
    fragment.setPlanRoot(unionNode);
  }

  /**
   * Wraps the trimmed-PK exchange consumer with {@link PaimonGlobalIndexAssignNode}.
   */
  public static void wrapGlobalIndexAssignIfNeeded(PlannerContext ctx, Analyzer analyzer,
      PlanFragment fragment, InsertStmt insertStmt) throws ImpalaException {
    if (!needsBootstrapUnion(insertStmt, analyzer.getQueryOptions())) return;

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
  public static PlanFragment wrapPartitionBucketExchangeIfNeeded(PlannerContext ctx,
      DistributedPlanner distributedPlanner, Analyzer analyzer, PlanFragment fragment,
      InsertStmt insertStmt, List<PlanFragment> fragments) throws ImpalaException {
    if (!needsBootstrapUnion(insertStmt, analyzer.getQueryOptions())) return fragment;

    TupleDescriptor tupleDesc =
        analyzer.getDescTbl().getTupleDesc(fragment.getPlanRoot().getTupleIds().get(0));
    List<Expr> shuffleExprs = PaimonWriteUtil.getPartitionAndAssignedBucketShuffleExprs(
        insertStmt, analyzer, tupleDesc);
    return distributedPlanner.createDmlFragment(
        fragment, insertStmt, analyzer, fragments, shuffleExprs, true);
  }

  private static TupleDescriptor createBootstrapTuple(
      Analyzer analyzer, InsertStmt insertStmt) {
    TupleDescriptor tupleDesc =
        analyzer.getDescTbl().createTupleDescriptor("paimon_cp_bootstrap");
    tupleDesc.setIsMaterialized(true);
    List<org.apache.impala.catalog.Column> hiveColumns =
        insertStmt.getTargetTable().getColumnsInHiveOrder();
    List<Expr> resultExprs = insertStmt.getResultExprs();
    Preconditions.checkState(hiveColumns.size() == resultExprs.size());
    for (int i = 0; i < resultExprs.size(); ++i) {
      SlotDescriptor slot = analyzer.addSlotDescriptor(tupleDesc);
      slot.setType(resultExprs.get(i).getType());
      slot.setLabel(hiveColumns.get(i).getName());
      slot.setIsMaterialized(true);
    }
    addCrossPartitionMetadataSlots(analyzer, tupleDesc);
    tupleDesc.computeMemLayout();
    return tupleDesc;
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

  private static boolean isCrossPartitionMetadataSlot(SlotDescriptor slot) {
    String label = slot.getLabel();
    return RECORD_KIND_SLOT_LABEL.equals(label)
        || ASSIGNED_BUCKET_SLOT_LABEL.equals(label)
        || VALUE_KIND_SLOT_LABEL.equals(label);
  }

  private static List<Expr> buildRowBranchExprs(InsertStmt insertStmt, Analyzer analyzer)
      throws ImpalaException {
    List<Expr> result = new ArrayList<>();
    for (Expr expr : insertStmt.getResultExprs()) {
      result.add(expr.clone());
    }
    result.add(recordKindLiteral(analyzer, RECORD_KIND_ROW));
    result.add(NullLiteral.create(Type.INT));
    result.add(NullLiteral.create(Type.TINYINT));
    return result;
  }

  /**
   * KEY_PART branch aligned with {@link InsertStmt#getResultExprs()}: trimmed PK and
   * partition columns come from the bootstrap scan; other positions are null.
   */
  private static List<Expr> buildKeyPartBranchExprs(Analyzer analyzer,
      TupleDescriptor bootstrapTuple, InsertStmt insertStmt, FileStoreTable paimonTable)
      throws ImpalaException {
    Set<String> keyCols = new HashSet<>();
    for (String pk : paimonTable.schema().trimmedPrimaryKeys()) {
      keyCols.add(pk.toLowerCase());
    }
    for (String part : paimonTable.partitionKeys()) {
      keyCols.add(part.toLowerCase());
    }

    List<Expr> resultExprs = insertStmt.getResultExprs();
    List<SlotDescriptor> bootstrapSlots = bootstrapTuple.getSlots();
    Preconditions.checkState(bootstrapSlots.size() >= resultExprs.size());
    List<Expr> result = new ArrayList<>();
    for (int i = 0; i < resultExprs.size(); ++i) {
      Expr resultExpr = resultExprs.get(i);
      if (isKeyPartColumn(resultExpr, keyCols)) {
        SlotRef slotRef = new SlotRef(bootstrapSlots.get(i));
        slotRef.analyze(analyzer);
        result.add(slotRef);
      } else {
        result.add(NullLiteral.create(resultExpr.getType()));
      }
    }
    result.add(recordKindLiteral(analyzer, RECORD_KIND_KEY_PART));
    SlotDescriptor bucketSlot = findCrossPartitionAssignedBucketSlot(bootstrapTuple);
    SlotRef bucketRef = new SlotRef(bucketSlot);
    bucketRef.analyze(analyzer);
    result.add(bucketRef);
    result.add(NullLiteral.create(Type.TINYINT));
    return result;
  }

  private static Expr recordKindLiteral(Analyzer analyzer, byte kind)
      throws ImpalaException {
    Expr literal = new NumericLiteral(Byte.toString(kind), Type.TINYINT);
    literal.analyze(analyzer);
    return literal;
  }

  private static boolean isKeyPartColumn(Expr resultExpr, Set<String> keyCols) {
    if (!(resultExpr instanceof SlotRef)) return false;
    SlotDescriptor desc = ((SlotRef) resultExpr).getDesc();
    if (desc == null) return false;
    String name = desc.getColumn() != null ? desc.getColumn().getName() : desc.getLabel();
    if (name == null) return false;
    return keyCols.contains(name.toLowerCase());
  }
}
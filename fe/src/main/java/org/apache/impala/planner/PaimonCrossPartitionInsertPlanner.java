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
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.SlotRef;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.analysis.TupleId;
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

    TupleDescriptor bootstrapTuple = createBootstrapTuple(analyzer, insertStmt);
    TupleId bootstrapTupleId = bootstrapTuple.getId();

    List<Expr> rowBranchExprs = buildRowBranchExprs(insertStmt);
    List<Expr> keyPartExprs = buildKeyPartBranchExprs(
        analyzer, bootstrapTuple, insertStmt, paimonTable);

    PaimonIndexBootstrapScanNode bootstrapNode = new PaimonIndexBootstrapScanNode(
        ctx.getNextNodeId(), bootstrapTupleId, feTable);
    bootstrapNode.init(analyzer);

    Preconditions.checkState(inputRoot.getTupleIds().size() == 1,
        "distributed cross-partition insert expects one output tuple");
    TupleId unionTupleId = inputRoot.getTupleIds().get(0);
    UnionNode unionNode = new UnionNode(ctx.getNextNodeId(), unionTupleId);
    unionNode.addChild(inputRoot, rowBranchExprs);
    unionNode.addChild(bootstrapNode, keyPartExprs);
    unionNode.init(analyzer);
    fragment.setPlanRoot(unionNode);
  }

  private static TupleDescriptor createBootstrapTuple(
      Analyzer analyzer, InsertStmt insertStmt) {
    TupleDescriptor tupleDesc =
        analyzer.getDescTbl().createTupleDescriptor("paimon_cp_bootstrap");
    tupleDesc.setIsMaterialized(true);
    for (Expr resultExpr : insertStmt.getResultExprs()) {
      SlotDescriptor slot = analyzer.addSlotDescriptor(tupleDesc);
      slot.setType(resultExpr.getType());
      slot.setIsMaterialized(true);
    }
    tupleDesc.computeMemLayout();
    return tupleDesc;
  }

  private static List<Expr> buildRowBranchExprs(InsertStmt insertStmt) {
    List<Expr> result = new ArrayList<>();
    for (Expr expr : insertStmt.getResultExprs()) {
      result.add(expr.clone());
    }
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
    Preconditions.checkState(resultExprs.size() == bootstrapSlots.size());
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
    return result;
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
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

package org.apache.impala.analysis;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.impala.analysis.paimon.PaimonAnalyzer;
import org.apache.impala.authorization.Privilege;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonCompactionUtil;
import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.Pair;
import org.apache.impala.planner.DataSink;
import org.apache.impala.planner.IcebergMergeNode;
import org.apache.impala.planner.PlanNode;
import org.apache.impala.planner.PlannerContext;
import org.apache.impala.planner.TableSink;
import org.apache.impala.planner.paimon.PaimonTableSink;
import org.apache.impala.thrift.TIcebergMergeSinkAction;
import org.apache.impala.thrift.TMergeCaseType;
import org.apache.impala.thrift.TSortingOrder;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.RowKind;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

/**
 * This class implements analysis of MERGE statements on Paimon tables.
 *
 * Like {@link IcebergMergeImpl}, it creates a SELECT statement that joins the target
 * and the source table reference by the ON clause and adds a 'row_present' column that
 * tells whether the target row, the source row, or both are present. The merge node
 * (the same plan node that is used for Iceberg) evaluates the merge cases on the result
 * and materializes the new target row together with a merge action.
 *
 * A Paimon primary-key table has no file position, so it is written with row kinds like
 * UPDATE and DELETE: every row that reaches the sink is written as a full row.
 * The row kind is derived from the merge action: the rows of DELETE cases are written
 * as DELETE, the rows of UPDATE and INSERT cases as UPDATE_AFTER. Under the deduplicate
 * merge engine of a fixed bucket table both are applied by the primary key.
 *
 * A target row that is matched by more than one source row is detected by the merge node
 * through the primary key of the target row.
 */
public class PaimonMergeImpl implements MergeImpl {
  private static final String MERGE_ACTION_TUPLE_NAME = "merge-action";

  private final MergeStmt mergeStmt_;
  private TableRef targetTableRef_;
  private TableRef sourceTableRef_;
  private final Expr on_;
  private FePaimonTable paimonTable_;
  private FileStoreTable fileStoreTable_;
  private SelectStmt queryStmt_;
  private TupleDescriptor mergeActionTuple_;
  private TupleId targetTupleId_;

  // One expression per column of the target table in Hive order: the non-partition
  // columns followed by the partition columns.
  private List<Expr> targetExpressions_ = new ArrayList<>();
  private List<Expr> partitionKeyExprs_ = new ArrayList<>();
  private List<Expr> shuffleExprs_ = new ArrayList<>();
  // The primary key columns of the target table.
  private List<Expr> targetIdentExprs_ = new ArrayList<>();
  // True if the table has no primary key and the statement has matched or NOT MATCHED BY
  // SOURCE cases: the data files are rewritten, see PaimonCowSupport.
  private boolean copyOnWrite_ = false;
  private PaimonCompactionUtil.Selection selection_ = null;
  private Expr rowPresentExpression_;
  private Expr mergeActionExpression_;
  // TINYINT expression that evaluates to the Paimon RowKind of each row.
  private Expr valueKindExpression_;

  public PaimonMergeImpl(MergeStmt stmt, TableRef target, TableRef source, Expr on) {
    mergeStmt_ = stmt;
    targetTableRef_ = target;
    sourceTableRef_ = source;
    on_ = on;
  }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    if (queryStmt_ != null) {
      Preconditions.checkState(queryStmt_.fromClause_.size() == 2);
      sourceTableRef_ = analyzer.resolveTableRef(sourceTableRef_);
      targetTableRef_ = analyzer.resolveTableRef(targetTableRef_);
      queryStmt_.fromClause_.set(0, targetTableRef_);
      queryStmt_.fromClause_.set(1, sourceTableRef_);
    }
    setJoinParams();
    targetTableRef_.analyze(analyzer);

    if (targetTableRef_.isTableMaskingView()) {
      targetTableRef_ = ((InlineViewRef) targetTableRef_).getUnMaskedTableRef();
    }

    FeTable table = targetTableRef_.getTable();
    Preconditions.checkState(table instanceof FePaimonTable);
    paimonTable_ = (FePaimonTable) table;
    fileStoreTable_ = PaimonWriteUtil.getFileStoreTable(paimonTable_);
    Preconditions.checkNotNull(fileStoreTable_);
    copyOnWrite_ = fileStoreTable_.primaryKeys().isEmpty()
        && !mergeStmt_.hasOnlyInsertCases();
    if (copyOnWrite_) {
      PaimonAnalyzer.analyzeCopyOnWriteTarget(paimonTable_, analyzer, "MERGE");
      if (selection_ == null) {
        try {
          selection_ = PaimonCompactionUtil.selectFilesToRewrite(fileStoreTable_, null);
        } catch (ImpalaRuntimeException e) {
          throw new AnalysisException(e.getMessage(), e);
        }
      }
      if (selection_.isEmpty()) {
        // No data files to rewrite. Insert cases still append the unmatched source rows;
        // otherwise the statement changes nothing.
        boolean hasInsert = false;
        for (MergeCase mergeCase : mergeStmt_.getCases()) {
          if (mergeCase.caseType() == TMergeCaseType.INSERT) {
            hasInsert = true;
            break;
          }
        }
        if (!hasInsert) {
          mergeStmt_.setIsNoOp();
          return;
        }
        copyOnWrite_ = false;
      } else {
        setJoinParams();
      }
    } else {
      PaimonAnalyzer.analyzeMergeTarget(paimonTable_, analyzer,
          mergeStmt_.hasOnlyInsertCases());
    }

    // Registers every column of the target table, so that the scan materializes all of
    // them in the order of the table. The merge node writes the new target row in the
    // slot order of the target tuple.
    for (Column column : paimonTable_.getColumnsInHiveOrder()) {
      Path slotPath =
          new Path(targetTableRef_.desc_, Collections.singletonList(column.getName()));
      slotPath.resolve();
      analyzer.registerSlotRef(slotPath);
    }

    sourceTableRef_.analyze(analyzer);

    rowPresentExpression_ = IcebergMergeQueryGenerator.buildRowPresentExpression(
        targetTableRef_, sourceTableRef_);
    targetExpressions_ =
        IcebergMergeQueryGenerator.buildTargetExpressions(targetTableRef_);
    queryStmt_ = createQueryStmt();
    queryStmt_.analyze(analyzer);

    targetTupleId_ = targetTableRef_.getId();
    addMergeActionTuple(analyzer);
    buildValueKindExpression(analyzer);
    buildKeyExprs();

    analyzer.registerPrivReq(
        builder -> builder.onTable(paimonTable_).allOf(Privilege.ALL).build());
    analyzer.getDescTbl().setTargetTable(paimonTable_);
  }

  /**
   * Creates the statement
   * SELECT /&#42; +straight_join &#42;/ row_present, target.*, source.*
   * FROM target [FULL OUTER | INNER] JOIN source ON &lt;on-clause&gt;.
   */
  private SelectStmt createQueryStmt() {
    List<SelectListItem> selectListItems = Lists.newArrayList();
    SelectList selectList = new SelectList(selectListItems);
    // Straight join hint is required to fix the join sides.
    selectList.setPlanHints(Collections.singletonList(new PlanHint("straight_join")));
    selectListItems.add(new SelectListItem(rowPresentExpression_, "row_present"));
    for (Expr expr : targetExpressions_) {
      selectListItems.add(new SelectListItem(expr, null));
    }
    selectListItems.add(SelectListItem.createStarItem(
        Collections.singletonList(sourceTableRef_.getUniqueAlias())));
    FromClause fromClause =
        new FromClause(Lists.newArrayList(targetTableRef_, sourceTableRef_));
    return new SelectStmt(selectList, fromClause, null, null, null, null, null);
  }

  /**
   * Creating a join between target table and the source expression. If the merge
   * statement contains only matched cases, the join can be an inner join, if
   * both matched and not matched cases are present, it must be a full outer join. If it
   * only inserts the unmatched source rows, the target rows are not needed, so the join
   * keeps all source rows (a right outer join with the target as the left side).
   */
  private void setJoinParams() {
    if (copyOnWrite_) {
      // The rewritten files must keep every target row that is not deleted, so the join
      // keeps all target rows.
      if (mergeStmt_.hasOnlyMatchedCases()) {
        sourceTableRef_.setJoinOp(JoinOperator.LEFT_OUTER_JOIN);
      } else {
        sourceTableRef_.setJoinOp(JoinOperator.FULL_OUTER_JOIN);
      }
    } else if (mergeStmt_.hasOnlyMatchedCases()) {
      sourceTableRef_.setJoinOp(JoinOperator.INNER_JOIN);
    } else if (mergeStmt_.hasOnlyInsertCases()) {
      sourceTableRef_.setJoinOp(JoinOperator.RIGHT_OUTER_JOIN);
    } else {
      sourceTableRef_.setJoinOp(JoinOperator.FULL_OUTER_JOIN);
    }
    sourceTableRef_.setOnClause(on_);
    sourceTableRef_.setLeftTblRef(targetTableRef_);
  }

  /**
   * Creates a new tuple descriptor that holds a TINYINT slot which stores whether the
   * row after the evaluation of the merge cases is deleted, inserted or updated. This
   * tuple is null until the rows pass the merge node.
   */
  private void addMergeActionTuple(Analyzer analyzer) {
    mergeActionTuple_ =
        analyzer.getDescTbl().createTupleDescriptor(MERGE_ACTION_TUPLE_NAME);

    SlotDescriptor sd = analyzer.addSlotDescriptor(mergeActionTuple_);
    sd.setType(Type.TINYINT);
    sd.setIsMaterialized(true);
    sd.setIsNullable(false);

    mergeActionExpression_ = new SlotRef(sd);
    sd.setSourceExpr(mergeActionExpression_);
  }

  /**
   * Builds the expression that maps the merge action to the Paimon row kind:
   * if(merge_action = DELETE, RowKind.DELETE, RowKind.UPDATE_AFTER). An append-only
   * table only accepts INSERT rows, so all its rows are INSERT.
   */
  private void buildValueKindExpression(Analyzer analyzer) throws AnalysisException {
    if (fileStoreTable_.primaryKeys().isEmpty()) {
      valueKindExpression_ = CastExpr.createExplicit(new TypeDef(Type.TINYINT),
          NumericLiteral.create(RowKind.INSERT.toByteValue()));
      valueKindExpression_.analyze(analyzer);
      return;
    }
    Expr isDelete = new BinaryPredicate(BinaryPredicate.Operator.EQ,
        mergeActionExpression_.clone(),
        NumericLiteral.create(TIcebergMergeSinkAction.DELETE.getValue()));
    Expr ifExpr = new FunctionCallExpr("if", Lists.newArrayList(isDelete,
        NumericLiteral.create(RowKind.DELETE.toByteValue()),
        NumericLiteral.create(RowKind.UPDATE_AFTER.toByteValue())));
    valueKindExpression_ = CastExpr.createExplicit(new TypeDef(Type.TINYINT), ifExpr);
    valueKindExpression_.analyze(analyzer);
  }

  /**
   * Builds the partition key, shuffle and primary key expressions from the expressions
   * of the target columns.
   */
  private void buildKeyExprs() {
    List<Column> columns = paimonTable_.getColumnsInHiveOrder();
    partitionKeyExprs_ = new ArrayList<>();
    for (String partitionKey : fileStoreTable_.partitionKeys()) {
      Column col = paimonTable_.getColumn(partitionKey.toLowerCase());
      Preconditions.checkNotNull(col);
      partitionKeyExprs_.add(targetExpressions_.get(columns.indexOf(col)));
    }
    shuffleExprs_ = PaimonWriteUtil.buildFixedBucketShuffleExprs(
        paimonTable_, partitionKeyExprs_, targetExpressions_);
    targetIdentExprs_ = new ArrayList<>();
    if (copyOnWrite_) {
      // A target row matched by several source rows would write several rewritten rows.
      targetIdentExprs_ = Expr.cloneList(targetExpressions_);
      return;
    }
    for (String primaryKey : fileStoreTable_.primaryKeys()) {
      Column col = paimonTable_.getColumn(primaryKey.toLowerCase());
      Preconditions.checkNotNull(col);
      targetIdentExprs_.add(targetExpressions_.get(columns.indexOf(col)).clone());
    }
  }

  @Override
  public void validateCases() throws AnalysisException {
    Set<String> primaryKeyNames = new HashSet<>();
    for (String key : fileStoreTable_.primaryKeys()) {
      primaryKeyNames.add(key.toLowerCase());
    }
    Set<String> partitionKeyNames = new HashSet<>();
    for (String key : fileStoreTable_.partitionKeys()) {
      partitionKeyNames.add(key.toLowerCase());
    }
    Set<String> fixedNames = new HashSet<>(partitionKeyNames);
    if (copyOnWrite_ && fileStoreTable_.bucketMode() == BucketMode.HASH_FIXED) {
      for (String key : PaimonWriteUtil.getBucketKeys(fileStoreTable_)) {
        fixedNames.add(key.toLowerCase());
      }
    }
    for (MergeCase mergeCase : mergeStmt_.getCases()) {
      if (!(mergeCase instanceof MergeUpdate)) continue;
      for (Pair<SlotRef, Expr> assignment : ((MergeUpdate) mergeCase).getAssignments()) {
        String column =
            assignment.first.getResolvedPath().destColumn().getName().toLowerCase();
        if (primaryKeyNames.contains(column)) {
          throw new AnalysisException(String.format(
              "Cannot UPDATE primary key column '%s' of Paimon table %s in a MERGE " +
              "statement", column, paimonTable_.getFullName()));
        }
        if (copyOnWrite_ && fixedNames.contains(column)) {
          throw new AnalysisException(String.format(
              "Cannot UPDATE partitioning or bucket key column '%s' of append-only "
                  + "Paimon table %s in a MERGE statement", column,
              paimonTable_.getFullName()));
        }
        if (partitionKeyNames.contains(column)) {
          throw new AnalysisException(String.format(
              "Cannot UPDATE partitioning column '%s' of Paimon table %s in a MERGE " +
              "statement", column, paimonTable_.getFullName()));
        }
      }
    }
  }

  @Override
  public DataSink createDataSink() {
    int numNonClusteringCols = paimonTable_.getNonClusteringColumns().size();
    List<Expr> nonClusteringExprs =
        new ArrayList<>(targetExpressions_.subList(0, numNonClusteringCols));
    // A copy-on-write MERGE writes only DATA rows, so it has no row kind column.
    return copyOnWrite_
        ? new PaimonTableSink(paimonTable_, partitionKeyExprs_, nonClusteringExprs,
            false, false, TableSink.Op.INSERT, null)
        : new PaimonTableSink(paimonTable_, partitionKeyExprs_, nonClusteringExprs,
            false, false, TableSink.Op.MERGE, valueKindExpression_);
  }

  @Override
  public PaimonCompactionUtil.Selection getPaimonSelection() {
    boolean hasFiles = copyOnWrite_ && selection_ != null && !selection_.isEmpty();
    return hasFiles ? selection_ : null;
  }

  @Override
  public void substituteResultExprs(ExprSubstitutionMap smap, Analyzer analyzer) {
    targetExpressions_ = Expr.substituteList(targetExpressions_, smap, analyzer, true);
    partitionKeyExprs_ = Expr.substituteList(partitionKeyExprs_, smap, analyzer, true);
    shuffleExprs_ = Expr.substituteList(shuffleExprs_, smap, analyzer, true);
    mergeActionExpression_ = mergeActionExpression_.substitute(smap, analyzer, true);
    valueKindExpression_ = valueKindExpression_.substitute(smap, analyzer, true);
    for (MergeCase mergeCase : mergeStmt_.getCases()) {
      mergeCase.substituteResultExprs(smap, analyzer);
    }
  }

  @Override
  public List<Expr> getResultExprs() {
    List<Expr> result = Lists.newArrayList(targetExpressions_);
    result.add(mergeActionExpression_);
    return result;
  }

  @Override
  public List<Expr> getPartitionKeyExprs() { return partitionKeyExprs_; }

  /**
   * Rows of a fixed bucket table are hash-partitioned on the partition keys and the
   * bucket keys, so that rows of the same primary key reach the same writer.
   */
  @Override
  public List<Expr> getShuffleExprs() { return shuffleExprs_; }

  @Override
  public List<Expr> getSortExprs() { return Collections.emptyList(); }

  @Override
  public TSortingOrder getSortingOrder() { return TSortingOrder.LEXICAL; }

  @Override
  public QueryStmt getQueryStmt() { return queryStmt_; }

  @Override
  public PlanNode getPlanNode(PlannerContext ctx, PlanNode child, Analyzer analyzer)
      throws ImpalaException {
    // Passing copies to the merge node to handle cases where the row descriptor of
    // the sink and the merge node differs.
    List<MergeCase> copyOfCases =
        mergeStmt_.getCases().stream().map(MergeCase::clone).collect(Collectors.toList());
    IcebergMergeNode mergeNode = new IcebergMergeNode(ctx.getNextNodeId(), child,
        copyOfCases, rowPresentExpression_.clone(), buildExtraSlotExprs(analyzer),
        new ArrayList<>(), mergeActionTuple_, targetTupleId_,
        Expr.cloneList(targetIdentExprs_));
    if (copyOnWrite_) mergeNode.setCopyOnWriteMode(true, true);
    mergeNode.init(analyzer);
    return mergeNode;
  }

  /**
   * The scan of the target table can materialize more slots than the columns of the
   * table, e.g. the file path and the position of a row to apply deletion vectors. The
   * merge node writes all slots of the target tuple, so this returns NULL literals for
   * the slots after the columns. The target row of the sink does not use them.
   */
  private List<Expr> buildExtraSlotExprs(Analyzer analyzer) {
    List<SlotDescriptor> slots =
        analyzer.getTupleDesc(targetTupleId_).getMaterializedSlots();
    List<Expr> result = new ArrayList<>();
    for (int i = targetExpressions_.size(); i < slots.size(); ++i) {
      result.add(NullLiteral.create(slots.get(i).getType()));
    }
    return result;
  }

  @Override
  public void reset() {
    queryStmt_.reset();
    // TableRef resets are replacing references instead of resetting the object state
    targetTableRef_ = queryStmt_.fromClause_.get(0);
    sourceTableRef_ = queryStmt_.fromClause_.get(1);
    partitionKeyExprs_ = new ArrayList<>();
    shuffleExprs_ = new ArrayList<>();
    targetIdentExprs_ = new ArrayList<>();
  }
}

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

import static org.apache.impala.analysis.DmlStatementBase.createSlotRef;

import java.util.ArrayList;
import java.util.List;

import org.apache.impala.analysis.paimon.PaimonAnalyzer;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonCompactionUtil;
import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.planner.DataSink;
import org.apache.impala.planner.TableSink;
import org.apache.impala.planner.paimon.PaimonTableSink;
import org.apache.impala.util.ExprUtil;
import org.apache.paimon.table.FileStoreTable;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

class PaimonDeleteImpl extends ModifyImpl {
  private final FePaimonTable targetTable_;
  private final FileStoreTable paimonTable_;

  // True if the table has no primary key. The statement then rewrites the data files
  // that can hold a deleted row, see PaimonCowSupport.
  private boolean copyOnWrite_ = false;
  // The files the statement rewrites. Set once by analyze() if 'copyOnWrite_'.
  private PaimonCompactionUtil.Selection selection_ = null;

  private List<Expr> fullRowExprs_ = new ArrayList<>();
  private List<Expr> partitionKeyExprs_ = new ArrayList<>();
  private List<Expr> shuffleExprs_ = new ArrayList<>();

  PaimonDeleteImpl(ModifyStmt modifyStmt) {
    super(modifyStmt);
    targetTable_ = (FePaimonTable) modifyStmt.getTargetTable();
    paimonTable_ = PaimonWriteUtil.getFileStoreTable(targetTable_);
    Preconditions.checkNotNull(paimonTable_);
  }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    copyOnWrite_ = paimonTable_.primaryKeys().isEmpty();
    if (copyOnWrite_) {
      PaimonAnalyzer.analyzeCopyOnWriteTarget(targetTable_, analyzer, "DELETE");
    } else {
      PaimonAnalyzer.analyzeDeleteTarget(targetTable_, analyzer);
    }
    modifyStmt_.setMaxTableSinks(analyzer.getQueryOptions().getMax_fs_writers());
    Expr wherePredicate = modifyStmt_.getWherePredicate();
    if (wherePredicate == null
        || org.apache.impala.analysis.Expr.IS_TRUE_LITERAL.apply(wherePredicate)) {
      throw new AnalysisException("For deleting every row, please use TRUNCATE.");
    }
    if (copyOnWrite_ && selection_ == null) {
      selection_ = PaimonCowSupport.selectFiles(analyzer, targetTable_, paimonTable_,
          wherePredicate);
      if (!selection_.isEmpty()) {
        // The rewritten files keep the rows for which the predicate is not true.
        modifyStmt_.wherePredicate_ = new CompoundPredicate(
            CompoundPredicate.Operator.NOT, new FunctionCallExpr("coalesce",
                Lists.newArrayList(wherePredicate, new BoolLiteral(false))), null);
      }
    }
    if (copyOnWrite_ && selection_.isEmpty()) modifyStmt_.setIsNoOp();
  }

  @Override
  PaimonCompactionUtil.Selection getPaimonSelection() {
    return copyOnWrite_ && !selection_.isEmpty() ? selection_ : null;
  }

  @Override
  protected void buildAndValidateSelectExprs(Analyzer analyzer,
      List<SelectListItem> selectList) throws AnalysisException {
    List<Column> columns = modifyStmt_.table_.getColumnsInHiveOrder();
    for (Column col : columns) {
      fullRowExprs_.add(createSlotRef(analyzer,
          modifyStmt_.targetTableRef_.getUniqueAlias(), col.getName()));
    }

    for (String partitionKey : paimonTable_.partitionKeys()) {
      Column col = modifyStmt_.table_.getColumn(partitionKey.toLowerCase());
      Preconditions.checkNotNull(col);
      partitionKeyExprs_.add(fullRowExprs_.get(columns.indexOf(col)));
    }

    shuffleExprs_ = PaimonWriteUtil.buildFixedBucketShuffleExprs(
        modifyStmt_.table_, partitionKeyExprs_, fullRowExprs_);
    selectList.addAll(ExprUtil.exprsAsSelectList(fullRowExprs_));
  }

  @Override
  public void addCastsToAssignmentsInSourceStmt(Analyzer analyzer)
      throws AnalysisException {
    List<Column> columns = modifyStmt_.table_.getColumnsInHiveOrder();
    for (int i = 0; i < fullRowExprs_.size(); ++i) {
      Column col = columns.get(i);
      Expr resultExpr = sourceStmt_.resultExprs_.get(i);
      if (!col.getType().equals(resultExpr.getType())) {
        sourceStmt_.resultExprs_.set(i, resultExpr.castTo(col.getType()));
      }
    }
  }

  @Override
  public List<Expr> getPartitionKeyExprs() {
    return partitionKeyExprs_;
  }

  @Override
  public List<Expr> getShuffleExprs() {
    return shuffleExprs_;
  }

  @Override
  public void substituteResultExprs(ExprSubstitutionMap smap, Analyzer analyzer) {
    super.substituteResultExprs(smap, analyzer);
    fullRowExprs_ = Expr.substituteList(fullRowExprs_, smap, analyzer, true);
    partitionKeyExprs_ = Expr.substituteList(partitionKeyExprs_, smap, analyzer, true);
    shuffleExprs_ = Expr.substituteList(shuffleExprs_, smap, analyzer, true);
  }

  @Override
  public DataSink createDataSink() {
    Preconditions.checkState(modifyStmt_.table_ instanceof FePaimonTable);
    FeTable table = modifyStmt_.table_;
    int numNonClusteringCols = table.getNonClusteringColumns().size();
    List<Expr> nonClusteringExprs =
        new ArrayList<>(fullRowExprs_.subList(0, numNonClusteringCols));
    return new PaimonTableSink(table, partitionKeyExprs_, nonClusteringExprs, false,
        false, copyOnWrite_ ? TableSink.Op.INSERT : TableSink.Op.DELETE);
  }
}

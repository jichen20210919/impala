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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.impala.analysis.paimon.PaimonAnalyzer;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.Pair;
import org.apache.impala.planner.DataSink;
import org.apache.impala.planner.TableSink;
import org.apache.impala.planner.paimon.PaimonTableSink;
import org.apache.impala.util.ExprUtil;
import org.apache.paimon.table.FileStoreTable;

import com.google.common.base.Preconditions;

class PaimonUpdateImpl extends ModifyImpl {
  private final FePaimonTable targetTable_;
  private final FileStoreTable paimonTable_;

  private List<Expr> fullRowExprs_ = new ArrayList<>();
  private List<Expr> partitionKeyExprs_ = new ArrayList<>();
  private List<Expr> shuffleExprs_ = new ArrayList<>();

  PaimonUpdateImpl(ModifyStmt modifyStmt) {
    super(modifyStmt);
    targetTable_ = (FePaimonTable) modifyStmt.getTargetTable();
    paimonTable_ = PaimonWriteUtil.getFileStoreTable(targetTable_);
    Preconditions.checkNotNull(paimonTable_);
  }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    PaimonAnalyzer.analyzeUpdateTarget(targetTable_);
    modifyStmt_.setMaxTableSinks(analyzer.getQueryOptions().getMax_fs_writers());
  }

  @Override
  protected void buildAndValidateSelectExprs(Analyzer analyzer,
      List<SelectListItem> selectList) throws AnalysisException {
    Map<Integer, Expr> colToExprs = new HashMap<>();
    Set<String> primaryKeyNames = new HashSet<>();
    for (String pk : paimonTable_.primaryKeys()) {
      primaryKeyNames.add(pk.toLowerCase());
    }
    Set<String> partitionKeyNames = new HashSet<>();
    for (String pk : paimonTable_.partitionKeys()) {
      partitionKeyNames.add(pk.toLowerCase());
    }

    for (Pair<SlotRef, Expr> valueAssignment : modifyStmt_.assignments_) {
      SlotRef lhsSlotRef = valueAssignment.first;
      lhsSlotRef.analyze(analyzer);

      Expr rhsExpr = valueAssignment.second;
      DmlStatementBase.checkSubQuery(lhsSlotRef, rhsExpr);
      rhsExpr.analyze(analyzer);

      DmlStatementBase.checkCorrectTargetTable(lhsSlotRef, rhsExpr,
          modifyStmt_.targetTableRef_);
      DmlStatementBase.checkLhsIsColumnRef(lhsSlotRef, rhsExpr);

      Column c = lhsSlotRef.getResolvedPath().destColumn();
      if (primaryKeyNames.contains(c.getName().toLowerCase())) {
        throw new AnalysisException(String.format(
            "Cannot UPDATE primary key column '%s' of Paimon table %s",
            c.getName(), targetTable_.getFullName()));
      }
      rhsExpr = DmlStatementBase.checkTypeCompatibility(analyzer, c, rhsExpr,
          modifyStmt_.targetTableRef_);
      if (partitionKeyNames.contains(c.getName().toLowerCase())
          && modifyStmt_.fromClause_ != null && modifyStmt_.fromClause_.size() > 1
          && !rhsExpr.isConstant()) {
        throw new AnalysisException(String.format(
            "Cannot UPDATE partitioning column '%s' via UPDATE FROM statement with "
                + "multiple table refs, and when right-hand side '%s' is non-constant. "
                + "Use a MERGE statement instead.", lhsSlotRef.toSql(),
            rhsExpr.toSql()));
      }
      DmlStatementBase.checkLhsOnlyAppearsOnce(colToExprs, c, lhsSlotRef, rhsExpr);
      colToExprs.put(c.getPosition(), rhsExpr);
    }

    List<Column> columns = modifyStmt_.table_.getColumnsInHiveOrder();
    for (Column col : columns) {
      Expr expr = colToExprs.get(col.getPosition());
      if (expr == null) {
        expr = createSlotRef(analyzer, modifyStmt_.targetTableRef_.getUniqueAlias(),
            col.getName());
      }
      fullRowExprs_.add(expr);
    }
    PaimonAnalyzer.analyzeInsertResultExprs(fullRowExprs_);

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
        false, TableSink.Op.UPDATE);
  }
}

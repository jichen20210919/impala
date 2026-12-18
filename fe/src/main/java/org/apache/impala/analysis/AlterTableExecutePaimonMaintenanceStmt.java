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

import java.util.List;

import org.apache.impala.analysis.paimon.PaimonAnalyzer;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.thrift.TAlterTableExecutePaimonParams;
import org.apache.impala.thrift.TAlterTableExecuteParams;
import org.apache.impala.thrift.TAlterTableParams;
import org.apache.impala.thrift.TAlterTableType;

/**
 * Paimon-only ALTER TABLE EXECUTE actions: tags, branches, partition expiration,
 * mark-partition-done and manifest compaction.
 */
public class AlterTableExecutePaimonMaintenanceStmt extends AlterTableExecuteStmt {
  private final String action_;
  private String name_;
  private String fromRef_;
  private Long snapshotId_;
  private String partitionSpec_;

  public AlterTableExecutePaimonMaintenanceStmt(
      TableName tableName, FunctionCallExpr fnCallExpr) {
    super(tableName, fnCallExpr);
    action_ = fnCallExpr.getFnName().toString().toUpperCase();
  }

  @Override
  public String getOperation() { return "EXECUTE " + action_; }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    super.analyze(analyzer);
    FeTable table = getTargetTable();
    if (!(table instanceof FePaimonTable)) {
      throw new AnalysisException(String.format(
          "ALTER TABLE %s is only supported for Paimon tables: %s",
          getOperation(), table.getFullName()));
    }
    PaimonAnalyzer.analyzeAlterTableTarget((FePaimonTable) table);
    List<Expr> args = fnCallExpr_.getParams().exprs();
    switch (action_) {
      case "CREATE_TAG":
        requireCount(args, 1, 2,
            "EXECUTE CREATE_TAG('name' [, snapshot_id]) must have one or two "
                + "parameters");
        name_ = stringArg(args.get(0), "EXECUTE CREATE_TAG: name");
        if (args.size() == 2) snapshotId_ = longArg(analyzer, args.get(1));
        break;
      case "DELETE_TAG":
      case "DELETE_BRANCH":
      case "FAST_FORWARD":
      case "ROLLBACK_TO_TAG":
        requireCount(args, 1, 1, usageOne(action_));
        name_ = stringArg(args.get(0), "EXECUTE " + action_ + ": name");
        break;
      case "CREATE_BRANCH":
        requireCount(args, 1, 2,
            "EXECUTE CREATE_BRANCH('name' [, tag]) must have one or two parameters");
        name_ = stringArg(args.get(0), "EXECUTE CREATE_BRANCH: name");
        if (args.size() == 2) {
          fromRef_ = stringArg(args.get(1), "EXECUTE CREATE_BRANCH: tag");
        }
        break;
      case "EXPIRE_PARTITIONS":
        requireCount(args, 0, 0,
            "EXECUTE EXPIRE_PARTITIONS() must have no parameters");
        if (((FePaimonTable) table).getNumClusteringCols() == 0) {
          throw new AnalysisException(
              "EXECUTE EXPIRE_PARTITIONS() requires a partitioned Paimon table");
        }
        break;
      case "MARK_PARTITION_DONE":
        requireCount(args, 1, 1,
            "EXECUTE MARK_PARTITION_DONE('partition_spec') must have one parameter");
        partitionSpec_ = stringArg(args.get(0),
            "EXECUTE MARK_PARTITION_DONE: partition_spec");
        break;
      case "COMPACT_MANIFEST":
        requireCount(args, 0, 0,
            "EXECUTE COMPACT_MANIFEST() must have no parameters");
        break;
      default:
        throw new AnalysisException("Unexpected Paimon EXECUTE action: " + action_);
    }
  }

  private static String usageOne(String action) {
    return "EXECUTE " + action + "('name') must have one parameter";
  }

  private static void requireCount(List<Expr> args, int min, int max, String message)
      throws AnalysisException {
    if (args.size() < min || args.size() > max) {
      throw new AnalysisException(message);
    }
  }

  private static String stringArg(Expr expr, String what) throws AnalysisException {
    if (!(expr instanceof StringLiteral)) {
      throw new AnalysisException(what + " must be a string literal");
    }
    String value = ((StringLiteral) expr).getUnescapedValue();
    if (value.isEmpty()) {
      throw new AnalysisException(what + " must not be empty");
    }
    return value;
  }

  private static long longArg(Analyzer analyzer, Expr expr) throws AnalysisException {
    expr.analyze(analyzer);
    if (!expr.isConstant() || !expr.getType().isIntegerType()) {
      throw new AnalysisException(
          "EXECUTE CREATE_TAG: snapshot_id must be an integer literal");
    }
    return expr.evalToInteger(analyzer, "EXECUTE CREATE_TAG");
  }

  @Override
  public TAlterTableParams toThrift() {
    TAlterTableParams params = super.toThrift();
    params.setAlter_type(TAlterTableType.EXECUTE);
    TAlterTableExecutePaimonParams paimonParams = new TAlterTableExecutePaimonParams();
    paimonParams.setAction(action_);
    if (name_ != null) paimonParams.setName(name_);
    if (fromRef_ != null) paimonParams.setFrom_ref(fromRef_);
    if (snapshotId_ != null) paimonParams.setSnapshot_id(snapshotId_);
    if (partitionSpec_ != null) paimonParams.setPartition_spec(partitionSpec_);
    TAlterTableExecuteParams executeParams = new TAlterTableExecuteParams();
    executeParams.setPaimon_params(paimonParams);
    params.setSet_execute_params(executeParams);
    return params;
  }
}

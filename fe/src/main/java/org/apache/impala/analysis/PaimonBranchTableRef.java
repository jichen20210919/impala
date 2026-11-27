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

import com.google.common.base.Preconditions;

import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonBranchTable;
import org.apache.impala.common.AnalysisException;

/**
 * TableRef for Paimon branch tables (db.tbl.branch_NAME). Privileges are checked
 * against the base table.
 */
public class PaimonBranchTableRef extends TableRef {

  public PaimonBranchTableRef(TableRef tableRef, Path resolvedPath) {
    super(tableRef);
    Preconditions.checkState(resolvedPath.isResolved());
    Preconditions.checkState(resolvedPath.isRootedAtTable());
    Preconditions.checkState(resolvedPath.getRootTable() instanceof PaimonBranchTable);
    resolvedPath_ = resolvedPath;
    if (hasExplicitAlias()) return;
    FePaimonTable baseTable = getBaseTable();
    aliases_ = new String[] {
        baseTable.getTableName().toString().toLowerCase(),
        baseTable.getName().toLowerCase()};
  }

  private FePaimonTable getBaseTable() {
    return ((PaimonBranchTable) resolvedPath_.getRootTable()).getBase();
  }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    if (isAnalyzed_) return;
    analyzer.registerAuthAndAuditEvent(getBaseTable(), priv_, requireGrantOption_);
    analyzeTimeTravel(analyzer);
    desc_ = analyzer.registerTableRef(this);
    isAnalyzed_ = true;
    analyzeHints(analyzer);
    analyzeJoin(analyzer);
  }
}

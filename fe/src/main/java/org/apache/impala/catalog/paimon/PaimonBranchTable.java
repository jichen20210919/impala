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

package org.apache.impala.catalog.paimon;

import com.google.common.base.Preconditions;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.TableName;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.BranchManager;

import java.util.List;
import java.util.Locale;

/**
 * Impala representation of a Paimon data table on a non-main branch, referenced as
 * db.tbl.branch_NAME. The API table is switched with FileStoreTable.switchToBranch.
 */
public class PaimonBranchTable extends SchemaAwareForwardingFePaimonTable
    implements FePaimonBranchSupport {
  public static final String BRANCH_PATH_PREFIX = "branch_";

  private final String branchName_;
  private final String pathToken_;
  private final Table table_;

  public PaimonBranchTable(FePaimonTable base, String pathToken)
      throws AnalysisException {
    super(base);
    Preconditions.checkNotNull(pathToken);
    pathToken_ = pathToken.toLowerCase(Locale.ROOT);
    Preconditions.checkArgument(isBranchPathToken(pathToken_));
    branchName_ = pathToken_.substring(BRANCH_PATH_PREFIX.length());
    if (branchName_.isEmpty()) {
      throw new AnalysisException(String.format(
          "Invalid empty branch name in path token '%s' for Paimon table %s",
          pathToken, base.getFullName()));
    }
    Table baseApiTable = base.getPaimonApiTable();
    if (!(baseApiTable instanceof FileStoreTable)) {
      throw new AnalysisException(String.format(
          "Branch reads are not supported for Paimon table %s", base.getFullName()));
    }
    FileStoreTable fileStoreTable = (FileStoreTable) baseApiTable;
    BranchManager branchManager = fileStoreTable.branchManager();
    if (!branchManager.branchExists(branchName_)) {
      throw new AnalysisException(String.format(
          "Cannot find branch '%s' for Paimon table %s", branchName_,
          base.getFullName()));
    }
    try {
      table_ = fileStoreTable.switchToBranch(branchName_);
      Preconditions.checkNotNull(table_);
      readSchema(table_);
    } catch (ImpalaRuntimeException | RuntimeException e) {
      throw new AnalysisException(String.format(
          "Failed to load branch '%s' of Paimon table %s", branchName_,
          base.getFullName()), e);
    }
  }

  @Override
  public String getBranchName() { return branchName_; }

  /** Returns the third path component, e.g. branch_feature. */
  public String getPathToken() { return pathToken_; }

  @Override
  public Table getPaimonApiTable() { return table_; }

  @Override
  public String getFullName() { return super.getFullName() + "." + pathToken_; }

  @Override
  public TableName getTableName() {
    return new TableName(getDb().getName(), getName(), pathToken_);
  }

  public static boolean isBranchPathToken(String token) {
    return token != null
        && token.toLowerCase(Locale.ROOT).startsWith(BRANCH_PATH_PREFIX);
  }

  /**
   * Returns true if the path could refer to a Paimon branch table syntactically
   * (db.tbl.branch_NAME) and is not a Paimon metadata table path.
   */
  public static boolean canBePaimonBranchTable(List<String> tblRefPath) {
    if (tblRefPath == null || tblRefPath.size() < 3) return false;
    if (PaimonMetaTable.canBePaimonMetadataTable(tblRefPath)) return false;
    return isBranchPathToken(tblRefPath.get(2));
  }

  /**
   * Returns true if the table ref path refers to a valid Paimon branch table.
   */
  public static boolean isPaimonBranchTable(List<String> tblRefPath, Analyzer analyzer) {
    if (!canBePaimonBranchTable(tblRefPath)) return false;
    TableName virtualTableName =
        new TableName(tblRefPath.get(0), tblRefPath.get(1), tblRefPath.get(2));
    FeTable catalogTable = analyzer.getStmtTableCache().tables.get(virtualTableName);
    return catalogTable instanceof FePaimonTable;
  }
}

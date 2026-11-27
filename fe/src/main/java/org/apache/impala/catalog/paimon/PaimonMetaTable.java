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
import org.apache.impala.catalog.VirtualColumn;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.thrift.TTableStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.system.SystemTableLoader;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Impala representation of a Paimon metadata (system) table such as db.tbl.snapshots.
 * The schema and the data come from the system table that Paimon builds on top of the
 * base table. Metadata tables are always read with the JNI scanner.
 */
public class PaimonMetaTable extends SchemaAwareForwardingFePaimonTable
    implements FePaimonMetaSupport {
  // The row_tracking system table, which only exists for tables with row tracking
  // enabled.
  private static final String ROW_TRACKING_META_TABLE = "row_tracking";
  // Read-optimized data view of a primary-key table. Eligible for the native scanner.
  public static final String RO_META_TABLE = "ro";
  // Changelog / binlog system table. Always read with JNI; may contain ARRAY columns.
  public static final String BINLOG_META_TABLE = "binlog";

  private final String metaTableName_;
  private final Table table_;

  public PaimonMetaTable(FePaimonTable base, String metaTableName)
      throws AnalysisException {
    super(base);
    metaTableName_ = metaTableName.toLowerCase();
    Preconditions.checkArgument(isSupportedMetaTableName(metaTableName_));
    Table baseApiTable = base.getPaimonApiTable();
    if (!(baseApiTable instanceof FileStoreTable)) {
      throw new AnalysisException(String.format(
          "Metadata tables are not supported for Paimon table %s", base.getFullName()));
    }
    if (!isAvailableFor(metaTableName_, baseApiTable)) {
      throw new AnalysisException(String.format(
          "Metadata table %s is not available for Paimon table %s", metaTableName_,
          base.getFullName()));
    }
    try {
      table_ = SystemTableLoader.load(metaTableName_, (FileStoreTable) baseApiTable);
      Preconditions.checkNotNull(table_);
      readSchema(table_);
    } catch (ImpalaRuntimeException | RuntimeException e) {
      throw new AnalysisException(String.format(
          "Failed to load metadata table %s of Paimon table %s", metaTableName_,
          base.getFullName()), e);
    }
  }

  @Override
  public String getMetaTableName() { return metaTableName_; }

  @Override
  public Table getPaimonApiTable() { return table_; }

  @Override
  public String getFullName() { return super.getFullName() + "." + metaTableName_; }

  @Override
  public TableName getTableName() {
    return new TableName(getDb().getName(), getName(), metaTableName_);
  }

  /**
   * Metadata tables don't have the virtual columns, e.g. ROW__KIND, of the data table.
   */
  @Override
  public List<VirtualColumn> getVirtualColumns() { return Collections.emptyList(); }

  @Override
  public long getNumRows() { return -1; }

  @Override
  public TTableStats getTTableStats() { return new TTableStats(getNumRows()); }

  /**
   * Returns the sorted names of the metadata tables of the given Paimon table that can
   * be queried.
   */
  public static List<String> getSupportedMetaTableNames(FePaimonTable base) {
    Table baseApiTable = base.getPaimonApiTable();
    return SystemTableLoader.SYSTEM_TABLES.stream()
        .filter(PaimonMetaTable::isSupportedMetaTableName)
        .filter(name -> isAvailableFor(name, baseApiTable))
        .sorted()
        .collect(Collectors.toList());
  }

  /**
   * Returns false if the metadata table does not exist for the given table. The
   * row_tracking table needs row tracking to be enabled.
   */
  private static boolean isAvailableFor(String metaTableName, Table baseApiTable) {
    return !ROW_TRACKING_META_TABLE.equals(metaTableName)
        || PaimonUtil.isRowTrackingEnabled(baseApiTable);
  }

  private static boolean isSupportedMetaTableName(String name) {
    return SystemTableLoader.SYSTEM_TABLES.contains(name);
  }

  /** True when this metadata table is the read-optimized data view. */
  public boolean isReadOptimized() { return RO_META_TABLE.equals(metaTableName_); }

  /** True when this metadata table is the binlog / changelog view. */
  public boolean isBinlog() { return BINLOG_META_TABLE.equals(metaTableName_); }

  /**
   * Returns true if the path could refer to a Paimon metadata table in a syntactically
   * correct way, i.e. <db>.<tbl>.<metadata table>. Does not check whether the base table
   * is a Paimon table, so it can be called before the table is loaded.
   */
  public static boolean canBePaimonMetadataTable(List<String> tblRefPath) {
    if (tblRefPath == null || tblRefPath.size() < 3) return false;
    return isSupportedMetaTableName(tblRefPath.get(2).toLowerCase());
  }

  /**
   * Returns true if the table ref path refers to a valid Paimon metadata table.
   */
  public static boolean isPaimonMetadataTable(List<String> tblRefPath,
      Analyzer analyzer) {
    if (!canBePaimonMetadataTable(tblRefPath)) return false;
    TableName virtualTableName =
        new TableName(tblRefPath.get(0), tblRefPath.get(1), tblRefPath.get(2));
    // The base table is loaded and cached under the name of the virtual table. Once the
    // metadata table has been analyzed in the query, the cache returns it instead.
    FeTable catalogTable = analyzer.getStmtTableCache().tables.get(virtualTableName);
    return catalogTable instanceof FePaimonTable;
  }
}

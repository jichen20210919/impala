/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.impala.analysis.paimon;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Sets;

import org.apache.hadoop.hive.metastore.api.SQLPrimaryKey;
import org.apache.impala.analysis.AnalysisUtils;
import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.BinaryPredicate;
import org.apache.impala.analysis.ColumnDef;
import org.apache.impala.analysis.CreateTableStmt;
import org.apache.impala.analysis.DateLiteral;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.InsertStmt;
import org.apache.impala.analysis.IsNullPredicate;
import org.apache.impala.analysis.LiteralExpr;
import org.apache.impala.analysis.NullLiteral;
import org.apache.impala.analysis.PartitionKeyValue;
import org.apache.impala.analysis.PartitionSet;
import org.apache.impala.analysis.ShowStatsStmt;
import org.apache.impala.analysis.SlotRef;
import org.apache.impala.analysis.StringLiteral;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.PrimitiveType;
import org.apache.impala.catalog.ScalarType;
import org.apache.impala.catalog.Table;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonBranchTable;
import org.apache.impala.catalog.paimon.PaimonImpalaTypeUtils;
import org.apache.impala.catalog.paimon.PaimonIncrementalTable;
import org.apache.impala.catalog.paimon.PaimonMetaTable;
import org.apache.impala.catalog.paimon.PaimonTimeTravelTable;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.catalog.paimon.PaimonOverwriteSpec;
import org.apache.impala.catalog.paimon.PaimonSearchTable;
import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.planner.paimon.PaimonWriteRouter;
import org.apache.impala.thrift.TBucketType;
import org.apache.impala.thrift.THdfsFileFormat;
import org.apache.impala.thrift.TPaimonCatalog;
import org.apache.impala.thrift.TPaimonCrossPartitionInsertMode;
import org.apache.impala.thrift.TPaimonWriteTypeMode;
import org.apache.impala.thrift.TShowStatsParams;
import org.apache.impala.thrift.TTablePropertyType;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.options.OptionsUtils;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowPartitionComputer;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * Paimon analyzer utils to perform paimon-related analyze tasks.
 *
 * This class is used to reduce coupling of paimon-related implementation
 * with {@link Analyzer}.
 */
public class PaimonAnalyzer {

  /**
   * Error of every ALTER TABLE statement with a PARTITION clause on a Paimon table.
   */
  public static final String PARTITION_CLAUSE_NOT_SUPPORTED =
      "Partition clause is not supported for ALTER TABLE on Paimon tables. " +
      "Paimon partitions have no separate properties.";

  /**
   *  Check Paimon Create Table statement.
   * @param stmt
   * @param analyzer
   *
   */
  public static void analyzeCreateTableStmt(CreateTableStmt stmt, Analyzer analyzer)
      throws AnalysisException {

    // TODO: Not supported for now, try to enable later
    AnalysisUtils.throwIfNotNull(
        stmt.getCachingOp(), "A Paimon table cannot be cached in HDFS.");

    AnalysisUtils.throwIfTrue(
        stmt.getTblProperties().containsKey(CoreOptions.PARTITION.key()),
        "Can't specify 'partition' table property in Paimon DDL, " +
                "use PARTITIONED BY clause instead.");
    AnalysisUtils.throwIfTrue(
        stmt.geTBucketInfo().bucket_type != TBucketType.NONE,
        "CLUSTERED BY clause is not support by PAIMON now, " +
        "use property bucket-key instead.");
    // primary-key and PRIMARY KEY caused should not be both specified
    AnalysisUtils.throwIfTrue(
        stmt.getTblProperties().containsKey(CoreOptions.PRIMARY_KEY.key())
            && !stmt.getPrimaryKeys().isEmpty(),
        "Can't specify both PRIMARY KEY clause and 'primary-key' table property " +
                "in Paimon DDL.");
    analyzePaimonColumns(stmt, analyzer);
    analyzePaimonFormat(stmt, analyzer);
  }

  /**
   * Check a CREATE TABLE AS SELECT statement that creates a Paimon table.
   */
  public static void analyzeCreateTableAsSelect(CreateTableStmt stmt)
      throws AnalysisException {
    if (stmt.isExternal()) {
      throw new AnalysisException(
          "CREATE TABLE AS SELECT is not supported for external PAIMON tables.");
    }
    if (PaimonUtil.getTPaimonCatalog(stmt.getTblProperties())
        == TPaimonCatalog.HADOOP_CATALOG) {
      throw new AnalysisException(
          "CREATE TABLE AS SELECT is not supported for Paimon tables with hadoop " +
          "catalog.");
    }
  }

  /**
   *  Check Paimon Show Table Stats statement.
   * @param statsOp
   * @param analyzer
   *
   */
  public static void analyzeShowStatStmt(ShowStatsStmt statsOp, FePaimonTable table,
      Analyzer analyzer) throws AnalysisException {
    TShowStatsParams params = statsOp.toThrift();
    switch (params.getOp()) {
      case TABLE_STATS:
      case COLUMN_STATS: return;
      case PARTITIONS:
        if (!PaimonUtil.hasPartition(table.getPaimonApiTable())) {
          throw new AnalysisException("Table is not partitioned: " + table.getFullName());
        }
        break;
      default:
        throw new AnalysisException(
            statsOp.toSql() + " is not supported for Paimon Table");
    }
  }

  /**
   * Check that the target of an INSERT statement is a Paimon table Impala can write.
   * Honors {@code PAIMON_WRITE_TYPE}: NATIVE rejects tables gated to JNI; AUTO/JNI
   * require the JNI writer gates (native-only tables are not used yet).
   */
  public static void analyzeInsertStmt(FeTable table, Analyzer analyzer)
      throws AnalysisException {
    analyzeInsertStmt(table, analyzer, null);
  }

  public static void analyzeInsertStmt(FeTable table, Analyzer analyzer,
      InsertStmt insertStmt) throws AnalysisException {
    Preconditions.checkState(table instanceof FePaimonTable);
    FileStoreTable fileStoreTable =
        PaimonWriteUtil.getFileStoreTable((FePaimonTable) table);
    if (fileStoreTable == null) {
      throw new AnalysisException(String.format(
          "Impala does not support INSERT into Paimon table %s: not a file store table",
          table.getFullName()));
    }
    TPaimonWriteTypeMode mode = analyzer.getQueryOptions().getPaimon_write_type();
    if (mode == null) mode = TPaimonWriteTypeMode.AUTO;
    if (table instanceof PaimonBranchTable && mode == TPaimonWriteTypeMode.NATIVE) {
      throw new AnalysisException(String.format(
          "Impala cannot use native INSERT into Paimon branch %s: branch writes use "
              + "the JNI writer", table.getFullName()));
    }
    String nativeReason = PaimonWriteRouter.nativeFallbackReason(mode, fileStoreTable);
    if (PaimonWriteRouter.mustRejectNative(mode, nativeReason)) {
      throw new AnalysisException(String.format(
          "Impala cannot use native INSERT into Paimon table %s: %s",
          table.getFullName(), nativeReason));
    }
    TPaimonCrossPartitionInsertMode crossPartitionMode =
        TPaimonCrossPartitionInsertMode.OFF;
    if (analyzer.getQueryOptions().isSetPaimon_cross_partition_insert_mode()) {
      crossPartitionMode =
          analyzer.getQueryOptions().getPaimon_cross_partition_insert_mode();
    }
    // Native-eligible tables skip JNI-only gates. Otherwise require JNI writability.
    if (nativeReason != null) {
      String reason =
          PaimonWriteUtil.getUnsupportedWriteReason(fileStoreTable, crossPartitionMode);
      if (reason != null) {
        throw new AnalysisException(String.format(
            "Impala does not support INSERT into Paimon table %s: %s",
            table.getFullName(), reason));
      }
    }
    if (insertStmt != null && insertStmt.isOverwrite()) {
      PaimonOverwriteSpec owSpec =
          PaimonInsertOverwriteSpecs.resolve(insertStmt, fileStoreTable);
      String owReason = PaimonWriteUtil.getUnsupportedCrossPartitionOverwriteReason(
          fileStoreTable, owSpec, crossPartitionMode);
      if (owReason != null) {
        throw new AnalysisException(String.format(
            "Impala does not support INSERT OVERWRITE into Paimon table %s: %s",
            table.getFullName(), owReason));
      }
    }
  }

  /**
   * Checks that LOAD DATA can write into 'table'. LOAD DATA into a Paimon table is
   * executed as an INSERT from a temporary table over the source files, so the table
   * must be a base file store table that INSERT can write with the current query
   * options. The checks run before any file is touched.
   */
  public static void analyzeLoadDataTarget(FePaimonTable table, Analyzer analyzer)
      throws AnalysisException {
    if (table instanceof PaimonMetaTable || table instanceof PaimonTimeTravelTable
        || table instanceof PaimonIncrementalTable || table instanceof PaimonBranchTable
        || table instanceof PaimonSearchTable) {
      throw new AnalysisException(String.format(
          "Impala does not support LOAD DATA on Paimon system, time travel, branch or "
              + "search table: %s", table.getFullName()));
    }
    try {
      analyzeInsertStmt(table, analyzer);
    } catch (AnalysisException e) {
      throw new AnalysisException("LOAD DATA into a Paimon table is executed as an "
          + "INSERT. " + e.getMessage(), e);
    }
  }

  /**
   * Analyzes the PARTITION clause of LOAD DATA for a Paimon table. Paimon partitions
   * are not stored in the HMS, so PartitionSpec.analyze() cannot be used. The clause
   * must name every partition column once, with a constant value that is compatible
   * with the column type. The partition does not have to exist. Analyzes 'spec' in
   * place (DATE columns compared to string literals are converted to date literals)
   * and returns the PARTITION clause for the INSERT that LOAD DATA is rewritten to, with
   * the columns in table order, e.g. "PARTITION (dt='2024-01-01', hh=1)".
   */
  public static String analyzeLoadDataPartitionSpec(Analyzer analyzer,
      FePaimonTable table, List<PartitionKeyValue> spec) throws AnalysisException {
    if (table.getNumClusteringCols() == 0) {
      throw new AnalysisException("Table is not partitioned: " + table.getFullName());
    }
    Map<String, PartitionKeyValue> byName = new LinkedHashMap<>();
    for (PartitionKeyValue kv : spec) {
      if (kv.isDynamic()) {
        throw new AnalysisException(String.format("Dynamic partition key '%s' is not "
            + "supported in the PARTITION clause of LOAD DATA for Paimon tables. "
            + "Specify a value for every partition column or omit the clause.",
            kv.getColName()));
      }
      kv.analyze(analyzer);
      Column col = table.getColumn(kv.getColName());
      if (col == null) {
        throw new AnalysisException(String.format(
            "Partition column '%s' not found in table: %s", kv.getColName(),
            table.getFullName()));
      }
      if (!table.isClusteringColumn(col)) {
        throw new AnalysisException(String.format(
            "Column '%s' is not a partition column in table: %s", kv.getColName(),
            table.getFullName()));
      }
      if (byName.put(col.getName().toLowerCase(), kv) != null) {
        throw new AnalysisException("Duplicate partition key name: " + kv.getColName());
      }
    }
    if (byName.size() != table.getNumClusteringCols()) {
      throw new AnalysisException(String.format("Items in partition spec must exactly "
          + "match the partition columns in the table definition: %s (%d vs %d)",
          table.getFullName(), byName.size(), table.getNumClusteringCols()));
    }
    List<String> parts = new ArrayList<>();
    for (Column col : table.getClusteringColumns()) {
      PartitionKeyValue kv = byName.get(col.getName().toLowerCase());
      LiteralExpr literal = kv.getLiteralValue();
      if (!Expr.IS_NULL_LITERAL.apply(kv.getValue())) {
        Type colType = col.getType();
        Type literalType = kv.getValue().getType();
        Type compatibleType = Type.getAssignmentCompatibleType(
            colType, literalType, analyzer.getRegularCompatibilityLevel());
        if (!compatibleType.isValid()) {
          throw new AnalysisException(String.format("Value of partition spec "
              + "(column=%s) has incompatible type: '%s'. Expected type: '%s'.",
              kv.getColName(), literalType, colType));
        }
        if (!compatibleType.equals(colType)) {
          throw new AnalysisException(String.format("Partition key value may result "
              + "in loss of precision.\nWould need to cast '%s' to '%s' for partition "
              + "column: %s", kv.getValue().toSql(), colType, kv.getColName()));
        }
        if (colType.isDate() && literalType.isStringType()) {
          literal = new DateLiteral(literal.getStringValue());
        }
      }
      parts.add(quoteIdentifier(col.getName()) + "=" + literal.toSql());
    }
    return "PARTITION (" + String.join(", ", parts) + ")";
  }

  /**
   * Returns the PARTITION clause that makes every partition column of 'table' a
   * dynamic partition key, e.g. "PARTITION (`dt`, `hh`)".
   */
  public static String getDynamicPartitionClause(FePaimonTable table) {
    List<String> names = new ArrayList<>();
    for (Column col : table.getClusteringColumns()) {
      names.add(quoteIdentifier(col.getName()));
    }
    return "PARTITION (" + String.join(", ", names) + ")";
  }

  /**
   * Builds the select list that reads the columns of a source file, given by
   * 'fileColumns', in the order an INSERT into 'table' expects: the non-partition
   * columns followed by the partition columns, i.e. Hive order. Columns are matched by
   * name, ignoring case. Every table column must be present in the file and the file
   * must not have other columns, so that data is never dropped or shifted silently.
   */
  public static String buildLoadDataSelectListByName(FePaimonTable table,
      List<ColumnDef> fileColumns) throws AnalysisException {
    Map<String, String> fileColsByName = new LinkedHashMap<>();
    for (ColumnDef def : fileColumns) {
      fileColsByName.put(def.getColName().toLowerCase(), def.getColName());
    }
    List<String> select = new ArrayList<>();
    List<String> missing = new ArrayList<>();
    Set<String> used = new HashSet<>();
    for (Column col : table.getColumnsInHiveOrder()) {
      if (col.isHidden()) continue;
      String key = col.getName().toLowerCase();
      String fileCol = fileColsByName.get(key);
      if (fileCol == null) {
        missing.add(col.getName());
      } else {
        used.add(key);
        select.add(quoteIdentifier(fileCol));
      }
    }
    if (!missing.isEmpty()) {
      throw new AnalysisException(String.format("The source file of LOAD DATA has no "
          + "column(s) %s of Paimon table %s. Without a PARTITION clause, source files "
          + "must contain all table columns, including the partition columns, and "
          + "columns are matched by name.", missing, table.getFullName()));
    }
    List<String> extra = new ArrayList<>();
    for (Map.Entry<String, String> e : fileColsByName.entrySet()) {
      if (!used.contains(e.getKey())) extra.add(e.getValue());
    }
    if (!extra.isEmpty()) {
      throw new AnalysisException(String.format("The source file of LOAD DATA has "
          + "column(s) %s that are not columns of Paimon table %s.", extra,
          table.getFullName()));
    }
    return String.join(", ", select);
  }

  private static String quoteIdentifier(String name) {
    return "`" + name.replace("`", "``") + "`";
  }

  /**
   * Check that the target of an UPDATE statement is a primary-key Paimon table that the
   * JNI writer can write with row kinds. UPDATE emits UPDATE_AFTER rows, which only the
   * deduplicate merge engine on fixed bucket tables handles as a plain upsert.
   */
  public static void analyzeUpdateTarget(FePaimonTable table, Analyzer analyzer)
      throws AnalysisException {
    analyzeModifyTarget(table, analyzer, "UPDATE");
  }

  /**
   * Check that the target of a DELETE statement is a primary-key Paimon table that the
   * JNI writer can write with row kinds. DELETE emits DELETE rows, which only the
   * deduplicate merge engine on fixed bucket tables applies as a plain removal.
   */
  public static void analyzeDeleteTarget(FePaimonTable table, Analyzer analyzer)
      throws AnalysisException {
    analyzeModifyTarget(table, analyzer, "DELETE");
  }

  /**
   * Check that the target of a MERGE statement is a primary-key Paimon table that the
   * JNI writer can write with row kinds. MERGE emits UPDATE_AFTER rows for the UPDATE
   * and INSERT cases and DELETE rows for the DELETE cases, so the same tables as for
   * UPDATE and DELETE are supported. An append-only table without a primary key is also
   * supported if 'insertOnly' is true, i.e. all cases of the MERGE insert rows: the
   * unmatched source rows are appended.
   */
  public static void analyzeMergeTarget(FePaimonTable table, Analyzer analyzer,
      boolean insertOnly) throws AnalysisException {
    analyzeModifyTarget(table, analyzer, "MERGE", insertOnly);
  }

  /**
   * Check that 'table' is a Paimon table OPTIMIZE TABLE can rewrite. An append-only table
   * must be written by the writers with unaware bucket or fixed bucket mode. Sorting the
   * rewritten files ('sort') needs unaware bucket mode. Files that have deletion vectors
   * are rewritten and the vectors are dropped when the compact snapshot commits.
   *
   * A primary-key table can be compacted in HASH_FIXED, HASH_DYNAMIC and KEY_DYNAMIC
   * bucket mode, one bucket at a time. It cannot be sorted or limited by
   * 'fileSizeThresholdSet', because a full compaction rewrites every selected bucket.
   */
  public static void analyzeOptimizeTarget(FePaimonTable table, Analyzer analyzer,
      boolean sort, boolean fileSizeThresholdSet) throws AnalysisException {
    analyzeRewriteTarget(table, analyzer, "OPTIMIZE", sort, fileSizeThresholdSet);
  }

  /**
   * Check that the target of a UPDATE or DELETE statement ('operation') of an append-only
   * Paimon table can be changed by rewriting the data files that hold the changed rows,
   * like OPTIMIZE does. The rewritten files are committed in a compact snapshot.
   */
  public static void analyzeCopyOnWriteTarget(FePaimonTable table, Analyzer analyzer,
      String operation) throws AnalysisException {
    if (analyzer.getQueryOptions().getPaimon_write_type()
        == TPaimonWriteTypeMode.NATIVE) {
      throw new AnalysisException(String.format(
          "Impala cannot use native %s on Paimon table %s: %s is written by the JNI "
              + "writer", operation, table.getFullName(), operation));
    }
    analyzeRewriteTarget(table, analyzer, operation, false, false);
  }

  private static void analyzeRewriteTarget(FePaimonTable table, Analyzer analyzer,
      String operation, boolean sort, boolean fileSizeThresholdSet)
      throws AnalysisException {
    if (table instanceof PaimonMetaTable || table instanceof PaimonTimeTravelTable
        || table instanceof PaimonIncrementalTable || table instanceof PaimonBranchTable
        || table instanceof PaimonSearchTable) {
      throw new AnalysisException(String.format(
          "Impala does not support %s on Paimon system, time travel, branch or "
              + "search table: %s", operation, table.getFullName()));
    }
    FileStoreTable fileStoreTable = PaimonWriteUtil.getFileStoreTable(table);
    if (fileStoreTable == null) {
      throw new AnalysisException(String.format(
          "Impala does not support %s on Paimon table %s: not a file store table",
          operation, table.getFullName()));
    }
    boolean primaryKey = !fileStoreTable.primaryKeys().isEmpty();
    BucketMode bucketMode = fileStoreTable.bucketMode();
    String reason = null;
    if (primaryKey) {
      if (Boolean.parseBoolean(fileStoreTable.options().get("data-evolution.enabled"))
          || Boolean.parseBoolean(fileStoreTable.options().get("row-tracking.enabled"))) {
        reason = "tables with data evolution or row tracking are not supported";
      } else if (bucketMode != BucketMode.HASH_FIXED
          && bucketMode != BucketMode.HASH_DYNAMIC
          && bucketMode != BucketMode.KEY_DYNAMIC) {
        reason = String.format("bucket mode %s is not supported for tables with a "
            + "primary key", bucketMode);
      } else if (sort) {
        reason = "SORT BY is not supported for tables with a primary key";
      } else if (fileSizeThresholdSet) {
        reason = "FILE_SIZE_THRESHOLD_MB is not supported for tables with a primary "
            + "key, because the compaction rewrites every selected bucket";
      }
    } else if (Boolean.parseBoolean(
                   fileStoreTable.options().get("data-evolution.enabled"))
        || Boolean.parseBoolean(fileStoreTable.options().get("row-tracking.enabled"))) {
      reason = "tables with data evolution or row tracking are not supported";
    } else if (bucketMode != BucketMode.BUCKET_UNAWARE
        && bucketMode != BucketMode.HASH_FIXED) {
      reason = String.format("bucket mode %s is not supported", bucketMode);
    } else if (sort && bucketMode != BucketMode.BUCKET_UNAWARE) {
      reason = "SORT BY is only supported for tables with 'bucket' = '-1'";
    }
    if (reason != null) {
      throw new AnalysisException(String.format(
          "Impala does not support %s on Paimon table %s: %s",
          operation, table.getFullName(), reason));
    }
    if (primaryKey) {
      // Compaction writes no rows, so the KEY_DYNAMIC insert gates do not apply. The
      // JNI writer still has to accept the table and its column types.
      String jniReason =
          PaimonWriteUtil.getUnsupportedChangelogProducerForRewriteReason(fileStoreTable);
      if (jniReason == null) {
        jniReason = PaimonWriteUtil.getUnsupportedJniWriteReason(fileStoreTable,
            TPaimonCrossPartitionInsertMode.SINGLE);
      }
      if (jniReason != null) {
        throw new AnalysisException(String.format(
            "Impala does not support %s on Paimon table %s: the rewritten files "
                + "cannot be written. %s", operation, table.getFullName(), jniReason));
      }
      return;
    }
    try {
      analyzeInsertStmt(table, analyzer);
    } catch (AnalysisException e) {
      throw new AnalysisException(String.format(
          "Impala does not support %s on Paimon table %s: the rewritten files "
              + "cannot be written. %s", operation, table.getFullName(), e.getMessage()),
          e);
    }
  }

  /**
   * Returns true if the merge engine of 'table' gives the records that UPDATE, DELETE or
   * MERGE write the meaning the statement needs. The deduplicate engine keeps the newest
   * row of a key, so every statement works. The partial-update and aggregation engines
   * merge the values of a key, so an UPDATE would not replace a value with NULL and a
   * DELETE would retract values, unless the table removes the whole record on delete. So
   * only DELETE is supported on those tables, and only with that option. The first-row
   * engine ignores deletes.
   */
  private static boolean isMergeEngineSupported(FileStoreTable table,
      String operation) {
    CoreOptions.MergeEngine engine = table.coreOptions().mergeEngine();
    if (engine == CoreOptions.MergeEngine.DEDUPLICATE) return true;
    if (!"DELETE".equals(operation)) return false;
    if (engine == CoreOptions.MergeEngine.PARTIAL_UPDATE) {
      return Boolean.parseBoolean(
          table.options().get(PARTIAL_UPDATE_REMOVE_RECORD_KEY));
    }
    if (engine == CoreOptions.MergeEngine.AGGREGATE) {
      return Boolean.parseBoolean(table.options().get(AGGREGATION_REMOVE_RECORD_KEY));
    }
    return false;
  }

  // Table options of the merge engines that remove a whole record on delete.
  private static final String PARTIAL_UPDATE_REMOVE_RECORD_KEY =
      "partial-update.remove-record-on-delete";
  private static final String AGGREGATION_REMOVE_RECORD_KEY =
      "aggregation.remove-record-on-delete";

  private static void analyzeModifyTarget(FePaimonTable table, Analyzer analyzer,
      String operation) throws AnalysisException {
    analyzeModifyTarget(table, analyzer, operation, false);
  }

  /**
   * Returns the reason why the rows of an insert-only MERGE cannot be appended to the
   * append-only table 'table', or null if they can. The JNI writer appends the rows with
   * the INSERT row kind.
   */
  private static String getUnsupportedAppendMergeReason(FileStoreTable table) {
    if (Boolean.parseBoolean(table.options().get("data-evolution.enabled"))
        || Boolean.parseBoolean(table.options().get("row-tracking.enabled"))) {
      return "tables with data evolution or row tracking are not supported";
    }
    if (table.bucketMode() != BucketMode.BUCKET_UNAWARE
        && table.bucketMode() != BucketMode.HASH_FIXED) {
      return String.format("bucket mode %s is not supported", table.bucketMode());
    }
    return PaimonWriteUtil.getUnsupportedJniWriteReason(table);
  }

  private static void analyzeModifyTarget(FePaimonTable table, Analyzer analyzer,
      String operation, boolean appendInsertOnly) throws AnalysisException {
    if (table instanceof PaimonMetaTable || table instanceof PaimonTimeTravelTable
        || table instanceof PaimonIncrementalTable || table instanceof PaimonBranchTable
        || table instanceof PaimonSearchTable) {
      throw new AnalysisException(String.format(
          "Impala does not support %s on Paimon system, time travel, branch or search "
              + "table: %s", operation, table.getFullName()));
    }
    FileStoreTable fileStoreTable = PaimonWriteUtil.getFileStoreTable(table);
    if (fileStoreTable == null) {
      throw new AnalysisException(String.format(
          "Impala does not support %s on Paimon table %s: not a file store table",
          operation, table.getFullName()));
    }
    if (analyzer.getQueryOptions().getPaimon_write_type()
        == TPaimonWriteTypeMode.NATIVE) {
      throw new AnalysisException(String.format(
          "Impala cannot use native %s on Paimon table %s: %s is written by the JNI "
              + "writer", operation, table.getFullName(), operation));
    }
    String reason = null;
    if (fileStoreTable.primaryKeys().isEmpty()) {
      reason = appendInsertOnly ? getUnsupportedAppendMergeReason(fileStoreTable)
          : "the table has no primary key";
    } else if (fileStoreTable.bucketMode() != BucketMode.HASH_FIXED
        && fileStoreTable.bucketMode() != BucketMode.HASH_DYNAMIC) {
      reason = String.format("bucket mode %s is not supported",
          fileStoreTable.bucketMode());
    } else if (!isMergeEngineSupported(fileStoreTable, operation)) {
      reason = String.format("merge engine '%s' is not supported",
          fileStoreTable.coreOptions().mergeEngine());
    } else {
      reason = PaimonWriteUtil.getUnsupportedChangelogProducerForRewriteReason(
          fileStoreTable);
      if (reason == null) {
        reason = PaimonWriteUtil.getUnsupportedJniWriteReason(fileStoreTable);
      }
    }
    if (reason != null) {
      throw new AnalysisException(String.format(
          "Impala does not support %s on Paimon table %s: %s",
          operation, table.getFullName(), reason));
    }
  }

  /**
   * Check that 'table' is a Paimon table whose schema and options ALTER TABLE can change.
   */
  public static void analyzeAlterTableTarget(FePaimonTable table)
      throws AnalysisException {
    if (table instanceof PaimonMetaTable || table instanceof PaimonTimeTravelTable
        || table instanceof PaimonIncrementalTable) {
      throw new AnalysisException(String.format(
          "ALTER TABLE not allowed on Paimon system or time travel table: %s",
          table.getFullName()));
    }
    if (PaimonWriteUtil.getFileStoreTable(table) == null) {
      throw new AnalysisException(String.format(
          "ALTER TABLE not allowed on Paimon table %s: not a file store table",
          table.getFullName()));
    }
  }

  /**
   * Check a CREATE TABLE LIKE statement that creates or clones a Paimon table.
   * 'fileFormat' is the format of the new table, or null if it is the format of
   * 'srcTable'. Paimon tables can be created from Paimon tables and from HDFS tables.
   */
  public static void analyzeCreateTableLike(FeTable srcTable,
      @Nullable THdfsFileFormat fileFormat, boolean isExternal, boolean hasSortColumns)
      throws AnalysisException {
    if (srcTable instanceof FePaimonTable) {
      if (fileFormat != null && fileFormat != THdfsFileFormat.PAIMON) {
        throw new AnalysisException(String.format("CREATE TABLE LIKE is not " +
            "supported for creating %s table from Paimon table %s.", fileFormat,
            srcTable.getFullName()));
      }
      if (PaimonWriteUtil.getFileStoreTable((FePaimonTable) srcTable) == null) {
        throw new AnalysisException(String.format("CREATE TABLE LIKE is not " +
            "supported for Paimon table %s: not a file store table",
            srcTable.getFullName()));
      }
    } else {
      if (!(srcTable instanceof FeFsTable) || srcTable instanceof FeIcebergTable) {
        throw new AnalysisException(String.format("CREATE TABLE LIKE is not " +
            "supported for creating PAIMON table from table %s. The source table " +
            "must be a Paimon or HDFS table.", srcTable.getFullName()));
      }
      for (Column col : srcTable.getColumns()) {
        if (!PaimonImpalaTypeUtils.isSupportedColumnType(col.getType())) {
          throw new AnalysisException("Tables stored by Paimon do not support the " +
              "column " + col.getName() + " type: " + col.getType().toSql());
        }
      }
    }
    if (isExternal) {
      throw new AnalysisException(
          "CREATE EXTERNAL TABLE LIKE is not supported for PAIMON tables.");
    }
    if (hasSortColumns) {
      throw new AnalysisException(
          "SORT BY is not supported by CREATE TABLE LIKE for PAIMON tables.");
    }
  }

  /**
   * Check that 'table' can be renamed by ALTER TABLE RENAME TO. Tables in a Hadoop
   * catalog are identified by their path in the catalog, so they can't be renamed.
   */
  public static void analyzeAlterTableRename(FePaimonTable table)
      throws AnalysisException {
    analyzeAlterTableTarget(table);
    if (PaimonUtil.getTPaimonCatalog(table.getMetaStoreTable())
        == TPaimonCatalog.HADOOP_CATALOG) {
      throw new AnalysisException(String.format(
          "Cannot rename Paimon table %s that uses 'hadoop' as catalog.",
          table.getFullName()));
    }
  }

  /**
   * Analyzes the partition expressions of ALTER TABLE DROP PARTITION. Only conjunctions
   * of 'partcol = literal' and 'partcol IS NULL' predicates are supported, and they may
   * specify a subset of the partition columns. Returns the full specs of the existing
   * partitions that match, using Paimon field names and the default partition name for
   * NULL values.
   */
  public static List<Map<String, String>> analyzeDropPartition(Analyzer analyzer,
      FePaimonTable table, List<Expr> partitionExprs, boolean ifExists)
      throws AnalysisException {
    analyzeAlterTableTarget(table);
    if (table.getNumClusteringCols() == 0) {
      throw new AnalysisException("Table is not partitioned: " + table.getFullName());
    }
    FileStoreTable fst = PaimonWriteUtil.getFileStoreTable(table);
    String defaultName = fst.coreOptions().partitionDefaultName();
    Map<String, String> userSpec = new LinkedHashMap<>();
    for (Expr partitionExpr : partitionExprs) {
      partitionExpr.analyze(analyzer);
      partitionExpr.checkReturnsBool("Partition expr", false);
      for (Expr conjunct : partitionExpr.getConjuncts()) {
        Expr e = analyzer.getConstantFolder().rewrite(conjunct, analyzer);
        SlotRef slotRef = null;
        String value = null;
        if (e instanceof IsNullPredicate && !((IsNullPredicate) e).isNotNull()) {
          slotRef = ((IsNullPredicate) e).getBoundSlot();
        } else if (e instanceof BinaryPredicate
            && ((BinaryPredicate) e).getOp() == BinaryPredicate.Operator.EQ
            && e.getChild(1) instanceof LiteralExpr) {
          slotRef = e.getChild(0).unwrapSlotRef(true);
          if (!Expr.IS_NULL_LITERAL.apply(e.getChild(1))) {
            value = e.getChild(1) instanceof StringLiteral ?
                ((StringLiteral) e.getChild(1)).getUnescapedValue() :
                ((LiteralExpr) e.getChild(1)).getStringValue();
          }
        }
        if (slotRef == null) {
          throw new AnalysisException(String.format("Invalid partition expr %s. Only " +
              "'column = literal' and 'column IS NULL' predicates on partition " +
              "columns are supported for Paimon tables.", conjunct.toSql()));
        }
        Column col = slotRef.getDesc().getColumn();
        if (col == null || !table.isClusteringColumn(col)) {
          throw new AnalysisException("Partition exprs cannot contain non-partition " +
              "column(s): " + conjunct.toSql() + ".");
        }
        String fieldName = getPartitionFieldName(fst, col.getName());
        if (value == null || value.isEmpty()) value = defaultName;
        String oldValue = userSpec.put(fieldName, value);
        if (oldValue != null && !oldValue.equals(value)) {
          throw new AnalysisException(String.format(
              "Partition column %s is specified more than once.", col.getName()));
        }
      }
    }
    RowType partitionType = fst.rowType().project(fst.partitionKeys());
    Map<String, Object> userValues;
    try {
      userValues = InternalRowPartitionComputer.convertSpecToInternal(
          userSpec, partitionType, defaultName);
    } catch (RuntimeException e) {
      throw new AnalysisException(String.format("Invalid partition value in %s: %s",
          userSpec, e.getMessage()), e);
    }
    List<Map<String, String>> matches = new ArrayList<>();
    for (Partition partition : CatalogUtils.listPartitionsFromFileSystem(fst)) {
      Map<String, Object> values = InternalRowPartitionComputer.convertSpecToInternal(
          partition.spec(), partitionType, defaultName);
      boolean match = true;
      for (Map.Entry<String, Object> entry : userValues.entrySet()) {
        if (!Objects.equals(entry.getValue(), values.get(entry.getKey()))) {
          match = false;
          break;
        }
      }
      if (match) matches.add(new LinkedHashMap<>(partition.spec()));
    }
    if (matches.isEmpty() && !ifExists) {
      throw new AnalysisException("No matching partition(s) found.");
    }
    return matches;
  }

  private static String getPartitionFieldName(FileStoreTable table, String colName) {
    for (String key : table.partitionKeys()) {
      if (key.equalsIgnoreCase(colName)) return key;
    }
    throw new IllegalStateException("Not a partition column: " + colName);
  }

  /**
   * Check a column added by ALTER TABLE ADD COLUMNS.
   */
  public static void analyzeAlterTableAddColumn(ColumnDef col) throws AnalysisException {
    throwIfColumnTypeIsNotSupported(col);
  }

  /**
   * Check that column 'colName' can be dropped by ALTER TABLE DROP COLUMN.
   */
  public static void analyzeAlterTableDropColumn(FePaimonTable table, String colName)
      throws AnalysisException {
    if (isPrimaryKeyColumn(table, colName)) {
      throw new AnalysisException("Cannot drop primary key column: " + colName);
    }
  }

  /**
   * Check ALTER TABLE CHANGE COLUMN / ALTER COLUMN SET of column 'oldCol' to 'newCol'.
   * Primary key columns can only change their comment, other columns can also be
   * renamed and widened to a type that the Paimon readers convert without loss.
   */
  public static void analyzeAlterTableChangeColumn(FePaimonTable table, Column oldCol,
      ColumnDef newCol) throws AnalysisException {
    throwIfColumnTypeIsNotSupported(newCol);
    String oldName = oldCol.getName();
    boolean renamed = !oldName.equalsIgnoreCase(newCol.getColName());
    boolean retyped = !oldCol.getType().equals(newCol.getType());
    if ((renamed || retyped) && isPrimaryKeyColumn(table, oldName)) {
      throw new AnalysisException(String.format(
          "Cannot rename or change the type of primary key column: %s", oldName));
    }
    if (retyped && !isAllowedTypeChange(oldCol.getType(), newCol.getType())) {
      throw new AnalysisException(String.format(
          "Cannot change the type of column '%s' from %s to %s in a Paimon table. " +
          "Only widening of integer, FLOAT, DECIMAL, CHAR and VARCHAR types is " +
          "supported.", oldName, oldCol.getType().toSql(), newCol.getType().toSql()));
    }
  }

  /**
   * Check ALTER TABLE SET FILEFORMAT. It changes the 'file.format' option of the table,
   * so only the formats that Paimon tables are read and written with are allowed.
   * Existing data files keep their format.
   */
  public static void analyzeAlterTableSetFileFormat(FePaimonTable table,
      THdfsFileFormat fileFormat) throws AnalysisException {
    if (!isSupportedFileFormat(fileFormat)) {
      throw new AnalysisException(String.format("ALTER TABLE SET FILEFORMAT %s is " +
          "not supported on Paimon tables: %s. Supported formats are PARQUET, ORC " +
          "and AVRO.", fileFormat, table.getFullName()));
    }
  }

  /**
   * Check ALTER TABLE SET COLUMN STATS of 'col'. The stats are stored in the Paimon
   * statistics file, which has no number of true and false values. Impala also only
   * reads the stats of boolean, integer, floating point and string columns from it.
   */
  public static void analyzeAlterTableSetColumnStats(FePaimonTable table, Column col,
      Collection<String> statsKeys) throws AnalysisException {
    Type type = col.getType();
    if (!(type.isBoolean() || type.isIntegerType() || type.isFloatingPointType()
        || type.isString() || type.isVarchar() || type.isChar())) {
      throw new AnalysisException(String.format("Setting the stats of column '%s' " +
          "with type '%s' is not supported for Paimon tables.", col.getName(),
          type.toSql()));
    }
    for (String key : statsKeys) {
      if (key.equalsIgnoreCase("numTrues") || key.equalsIgnoreCase("numFalses")) {
        throw new AnalysisException(String.format("Setting the '%s' stats is not " +
            "supported for Paimon tables: the Paimon statistics don't have them.",
            key));
      }
    }
  }

  private static boolean isSupportedFileFormat(THdfsFileFormat fileFormat) {
    return fileFormat == THdfsFileFormat.PARQUET || fileFormat == THdfsFileFormat.ORC
        || fileFormat == THdfsFileFormat.AVRO;
  }

  /**
   * Check ALTER TABLE REPLACE COLUMNS. 'newCols' are the new non-partition columns of
   * the table. The statement is turned into drops of the columns that are missing,
   * widening of the type of the others and additions of the new columns, so:
   * - primary key columns can't be dropped or have their type changed,
   * - type changes must be allowed by {@link #isAllowedTypeChange},
   * - the columns that are kept must stay in their order, and the new columns must
   *   come after them, since Paimon appends new columns to the schema.
   */
  public static void analyzeAlterTableReplaceColumns(FePaimonTable table,
      List<ColumnDef> newCols) throws AnalysisException {
    List<Column> oldCols = new ArrayList<>();
    Map<String, Integer> oldIndex = new LinkedHashMap<>();
    for (Column col : table.getColumns()) {
      if (col.getPosition() < table.getNumClusteringCols()) continue;
      oldIndex.put(col.getName().toLowerCase(), oldCols.size());
      oldCols.add(col);
    }
    Set<String> newNames = new HashSet<>();
    for (ColumnDef newCol : newCols) newNames.add(newCol.getColName().toLowerCase());
    for (Column oldCol : oldCols) {
      if (!newNames.contains(oldCol.getName().toLowerCase())
          && isPrimaryKeyColumn(table, oldCol.getName())) {
        throw new AnalysisException("Cannot drop primary key column: "
            + oldCol.getName());
      }
    }
    int lastKept = -1;
    boolean seenNew = false;
    for (ColumnDef newCol : newCols) {
      throwIfColumnTypeIsNotSupported(newCol);
      Integer idx = oldIndex.get(newCol.getColName().toLowerCase());
      if (idx == null) {
        seenNew = true;
        continue;
      }
      if (seenNew || idx < lastKept) {
        throw new AnalysisException(String.format("Cannot reorder columns of a " +
            "Paimon table with REPLACE COLUMNS. The existing columns must keep their " +
            "order and the new columns must be listed after them: %s",
            newCol.getColName()));
      }
      lastKept = idx;
      Column oldCol = oldCols.get(idx);
      if (!oldCol.getType().equals(newCol.getType())) {
        if (isPrimaryKeyColumn(table, oldCol.getName())) {
          throw new AnalysisException(String.format(
              "Cannot rename or change the type of primary key column: %s",
              oldCol.getName()));
        }
        if (!isAllowedTypeChange(oldCol.getType(), newCol.getType())) {
          throw new AnalysisException(String.format(
              "Cannot change the type of column '%s' from %s to %s in a Paimon " +
              "table. Only widening of integer, FLOAT, DECIMAL, CHAR and VARCHAR " +
              "types is supported.", oldCol.getName(), oldCol.getType().toSql(),
              newCol.getType().toSql()));
        }
      }
    }
  }

  /**
   * Check the table property keys set or unset by ALTER TABLE SET/UNSET TBLPROPERTIES.
   * 'props' holds the new values for SET and is null for UNSET.
   */
  public static void analyzeAlterTableProperties(Collection<String> keys,
      @Nullable Map<String, String> props, PartitionSet partitionSet,
      TTablePropertyType target) throws AnalysisException {
    if (partitionSet != null) {
      throw new AnalysisException(PARTITION_CLAUSE_NOT_SUPPORTED);
    }
    if (target != TTablePropertyType.TBL_PROPERTY) {
      throw new AnalysisException(
          "SERDEPROPERTIES are not supported for Paimon tables.");
    }
    for (String key : keys) {
      if (PaimonUtil.ALTER_PROTECTED_PROPERTIES.contains(key)) {
        throw new AnalysisException(String.format(
            "Changing the '%s' table property is not supported for Paimon table.", key));
      }
    }
    if (props != null && Boolean.parseBoolean(
        props.get(Table.TBL_PROP_EXTERNAL_TABLE_PURGE))) {
      throw new AnalysisException(String.format(
          "Table property '%s' cannot be set to true for Paimon tables.",
          Table.TBL_PROP_EXTERNAL_TABLE_PURGE));
    }
  }

  private static boolean isPrimaryKeyColumn(FePaimonTable table, String colName) {
    for (String pk : table.getPaimonApiTable().primaryKeys()) {
      if (pk.equalsIgnoreCase(colName)) return true;
    }
    return false;
  }

  /**
   * Returns true if a column of type 'from' can be changed to type 'to': integer
   * widening, FLOAT to DOUBLE, DECIMAL precision increase with the same scale, and
   * CHAR/VARCHAR to a VARCHAR that is not shorter or to STRING.
   */
  public static boolean isAllowedTypeChange(Type from, Type to) {
    if (from.equals(to)) return true;
    if (!from.isScalarType() || !to.isScalarType()) return false;
    PrimitiveType f = from.getPrimitiveType();
    PrimitiveType t = to.getPrimitiveType();
    if (from.isIntegerType() && to.isIntegerType()) {
      return INTEGER_WIDTHS.indexOf(f) <= INTEGER_WIDTHS.indexOf(t);
    }
    if (f == PrimitiveType.FLOAT) return t == PrimitiveType.DOUBLE;
    if (f == PrimitiveType.DECIMAL && t == PrimitiveType.DECIMAL) {
      ScalarType fd = (ScalarType) from;
      ScalarType td = (ScalarType) to;
      return fd.decimalScale() == td.decimalScale()
          && fd.decimalPrecision() <= td.decimalPrecision();
    }
    if (f == PrimitiveType.CHAR || f == PrimitiveType.VARCHAR) {
      if (t == PrimitiveType.STRING) return true;
      return t == PrimitiveType.VARCHAR
          && ((ScalarType) from).getLength() <= ((ScalarType) to).getLength();
    }
    return false;
  }

  private static final List<PrimitiveType> INTEGER_WIDTHS = ImmutableList.of(
      PrimitiveType.TINYINT, PrimitiveType.SMALLINT, PrimitiveType.INT,
      PrimitiveType.BIGINT);

  /**
   *  Setup paimon related property.
   */
  private static void putPaimonProperty(CreateTableStmt stmt, String key, String value) {
    stmt.putGeneratedProperty(key, value);
  }

  /**
   *  Check paimon format related setting and update stmt object.
   */
  private static void analyzePaimonFormat(CreateTableStmt stmt, Analyzer analyzer)
      throws AnalysisException {
    Map<String, String> tblProperties = stmt.getTblProperties();
    Map<String, String> paimonTblProperties = OptionsUtils.convertToPropertiesPrefixKey(
        tblProperties, PaimonUtil.PAIMON_PROPERTY_PREFIX);
    boolean isExternal = stmt.isExternal();

    // A managed table cannot have 'external.table.purge' property set
    if (!isExternal
        && Boolean.parseBoolean(tblProperties.get(Table.TBL_PROP_EXTERNAL_TABLE_PURGE))) {
      throw new AnalysisException(String.format("Table property '%s' cannot be set to "
              + "true with a managed paimon table.",
          Table.TBL_PROP_EXTERNAL_TABLE_PURGE));
    }

    // External table with purging is not supported.
    if (stmt.isExternal()
        && Boolean.parseBoolean(
            tblProperties.getOrDefault(Table.TBL_PROP_EXTERNAL_TABLE_PURGE, "false"))) {
      throw new AnalysisException(" External table with purge is not supported.");
    }

    // check storage handler, add storage handler for compatibility.
    String handler = tblProperties.get(PaimonUtil.STORAGE_HANDLER);
    if (handler != null && !handler.equals(PaimonUtil.PAIMON_STORAGE_HANDLER)) {
      throw new AnalysisException("Invalid storage handler "
          + "specified for Paimon format: " + handler);
    }
    stmt.putGeneratedProperty(
        PaimonUtil.STORAGE_HANDLER, PaimonUtil.PAIMON_STORAGE_HANDLER);

    // enable the deletion-vector mode by default if not specified
    if (!paimonTblProperties.containsKey(CoreOptions.DELETION_VECTORS_ENABLED.key())
        && !paimonTblProperties.containsKey(
            CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key())) {
      putPaimonProperty(stmt, CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
    }

    // check format support
    String fileformat = paimonTblProperties.get(CoreOptions.FILE_FORMAT.key());
    HdfsFileFormat hdfsFileFormat = PaimonUtil.getPaimonFileFormat(fileformat);
    if (fileformat != null && hdfsFileFormat == null) {
      throw new AnalysisException(
          "Unsupported fileformat for Paimon table: " + fileformat);
    }

    // Determine the Paimon catalog being used. The default catalog is HiveCatalog.
    TPaimonCatalog catalog;
    try {
      catalog = PaimonUtil.getTPaimonCatalog(tblProperties);
    } catch (IllegalArgumentException e) {
      throw new AnalysisException(e.getMessage());
    }
    switch (catalog) {
      case HIVE_CATALOG: validateTableInHiveCatalog(stmt, tblProperties); break;
      case HADOOP_CATALOG: validateTableInHadoopCatalog(stmt, tblProperties); break;
      case REST_CATALOG: validateTableInRestCatalog(stmt, tblProperties); break;
      default:
        throw new AnalysisException(
            String.format("Unknown Paimon catalog type: %s", catalog));
    }

    // HMS will override 'external.table.purge' to 'TRUE' When 'paimon.catalog' is not
    // the Hive Catalog for managed tables.
    if (!isExternal && !catalog.equals(TPaimonCatalog.HIVE_CATALOG)
        && "false".equalsIgnoreCase(
            tblProperties.get(Table.TBL_PROP_EXTERNAL_TABLE_PURGE))) {
      analyzer.addWarning("The table property 'external.table.purge' will be set "
          + "to 'TRUE' on newly created managed Paimon tables.");
    }
  }

  /**
   *  Validate for hive catalog.
   * @param stmt
   * @param tblProperties
   */
  private static void validateTableInHiveCatalog(
      CreateTableStmt stmt, Map<String, String> tblProperties) throws AnalysisException {

    // Check if hadoop catalog related properties are defined in the hive catalog
    if (tblProperties.get(PaimonUtil.PAIMON_HADOOP_CATALOG_LOCATION) != null) {
      throw new AnalysisException(String.format("%s cannot be set for Paimon table "
              + "stored in hive.catalog",
          PaimonUtil.PAIMON_HADOOP_CATALOG_LOCATION));
    }
    if (tblProperties.get(PaimonUtil.PAIMON_TABLE_IDENTIFIER) != null) {
      throw new AnalysisException(String.format("%s cannot be set for Paimon table "
              + "stored in hive.catalog",
          PaimonUtil.PAIMON_TABLE_IDENTIFIER));
    }

    AnalysisUtils.throwIfTrue(stmt.isExternal() && stmt.getLocation() == null,
        "Location must be set for external Paimon table stored in hive catalog");
  }

  /**
   *  Validate for hadoop catalog.
   * @param stmt
   * @param tblProperties
   */
  private static void validateTableInHadoopCatalog(
      CreateTableStmt stmt, Map<String, String> tblProperties) throws AnalysisException {
    String catalogLoc = tblProperties.get(PaimonUtil.PAIMON_HADOOP_CATALOG_LOCATION);
    if (catalogLoc == null || catalogLoc.isEmpty()) {
      throw new AnalysisException(String.format("Table property '%s' is necessary "
              + "for Paimon table with 'hadoop.catalog'.",
          PaimonUtil.PAIMON_HADOOP_CATALOG_LOCATION));
    }

    // Table identifier should be specified for external table
    AnalysisUtils.throwIfTrue(stmt.isExternal()
            && tblProperties.get(PaimonUtil.PAIMON_TABLE_IDENTIFIER) == null,
        String.format(
            "Table property '%s' is necessary for Paimon table with 'hadoop.catalog'.",
            PaimonUtil.PAIMON_TABLE_IDENTIFIER));
  }

  /**
   * Validate for REST catalog. Requires an endpoint URI and, for external tables,
   * a table identifier in the REST catalog.
   */
  private static void validateTableInRestCatalog(
      CreateTableStmt stmt, Map<String, String> tblProperties) throws AnalysisException {
    String uri = tblProperties.get(PaimonUtil.PAIMON_REST_URI);
    if (uri == null || uri.isEmpty()) {
      throw new AnalysisException(String.format(
          "Table property '%s' is required for Paimon tables with 'rest' catalog.",
          PaimonUtil.PAIMON_REST_URI));
    }
    AnalysisUtils.throwIfTrue(stmt.isExternal()
            && tblProperties.get(PaimonUtil.PAIMON_TABLE_IDENTIFIER) == null,
        String.format(
            "Table property '%s' is required for external Paimon tables with "
                + "'rest' catalog.",
            PaimonUtil.PAIMON_TABLE_IDENTIFIER));
    AnalysisUtils.throwIfTrue(!stmt.isExternal(),
        "Managed Paimon tables with REST catalog are not supported; "
            + "create an EXTERNAL table that points at an existing REST table.");
  }

  /**
   * Check column type support for the column definitions.
   * @param columnDef
   */
  private static void throwIfColumnTypeIsNotSupported(ColumnDef columnDef)
      throws AnalysisException {
    if (!PaimonImpalaTypeUtils.isSupportedColumnType(columnDef.getType())) {
      throw new AnalysisException("Tables stored by Paimon do not support the column "
          + columnDef.getColName() + " type: " + columnDef.getType().toSql());
    }
  }

  /**
   * Complex type columns cannot be used as primary key or bucket key columns.
   */
  private static void throwIfComplexKeyColumn(Map<String, ColumnDef> complexCols,
      String colName, String option) throws AnalysisException {
    ColumnDef def = complexCols.get(colName.toLowerCase());
    if (def == null) return;
    throw new AnalysisException(String.format(
        "Complex type column '%s' (%s) cannot be used in '%s'", def.getColName(),
        def.getType().toSql(), option));
  }

  /**
   * Check column definitions of paimon table.
   * @param stmt
   * @param analyzer
   */
  private static void analyzePaimonColumns(CreateTableStmt stmt, Analyzer analyzer)
      throws AnalysisException {
    Set<String> colSets = Sets.newHashSet();
    Map<String, ColumnDef> complexCols = new HashMap<>();

    // Check if the columns definitions are supported
    for (ColumnDef col : stmt.getColumnDefs()) {
      if (!PaimonImpalaTypeUtils.isSupportedCreateColumnType(col.getType())) {
        throwIfColumnTypeIsNotSupported(col);
      }
      if (col.getType().isComplexType()) {
        complexCols.put(col.getColName().toLowerCase(), col);
      }
      colSets.add(col.getColName().toLowerCase());
    }

    // Check if the partition columns definitions are supported
    for (ColumnDef col : stmt.getPartitionColumnDefs()) {
      throwIfColumnTypeIsNotSupported(col);
      colSets.add(col.getColName().toLowerCase());
    }

    // Inline PRIMARY KEY clause columns must not be complex types.
    for (SQLPrimaryKey pk : stmt.getPrimaryKeys()) {
      throwIfComplexKeyColumn(
          complexCols, pk.getColumn_name(), CoreOptions.PRIMARY_KEY.key());
    }

    // Check if primary keys are in the column definitions
    if (stmt.getTblProperties().containsKey(CoreOptions.PRIMARY_KEY.key())) {
      List<String> colNames = PaimonUtil.extractColumnNames(
          stmt.getTblProperties().get(CoreOptions.PRIMARY_KEY.key()));
      for (String col : colNames) {
        AnalysisUtils.throwIfTrue(!colSets.contains(col),
            String.format(
                "Invalid col name %s specified in 'primary-key' table properties.", col));
        throwIfComplexKeyColumn(complexCols, col, CoreOptions.PRIMARY_KEY.key());
      }
    }

    // Check if bucket keys are in the column definitions
    if (stmt.getTblProperties().containsKey(CoreOptions.BUCKET_KEY.key())) {
      List<String> parts = PaimonUtil.extractColumnNames(
          stmt.getTblProperties().get(CoreOptions.BUCKET_KEY.key()));
      for (String col : parts) {
        AnalysisUtils.throwIfTrue(!colSets.contains(col),
            String.format(
                "Invalid col name %s specified in 'bucket-key' table properties.", col));
        throwIfComplexKeyColumn(complexCols, col, CoreOptions.BUCKET_KEY.key());
      }
    }

    // Check rule: Managed table does not support inferring schema from underlying paimon
    // table.
    if (stmt.getColumnDefs().isEmpty()) {
      AnalysisUtils.throwIfTrue(!stmt.isExternal(),
          "Managed table does not support inferring schema from underlying paimon table");
    }
  }
}

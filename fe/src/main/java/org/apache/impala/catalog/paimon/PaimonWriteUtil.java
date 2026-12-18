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
import com.google.common.collect.ImmutableSet;

import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.InsertStmt;
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.SlotRef;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.PaimonCrossPartitionInsertPlanner;
import org.apache.impala.thrift.TPaimonCrossPartitionInsertMode;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.ChangelogProducer;
import org.apache.paimon.CoreOptions.MergeEngine;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.TimestampType;

import org.apache.impala.analysis.Expr;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeTable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Helpers describing how Impala writes into a Paimon table (JNI and native sinks).
 * Native eligibility is decided by {@code PaimonWriteRouter}; this class holds shared
 * converter/type gates and write-only / single-writer policy.
 */
public class PaimonWriteUtil {
  // Column types the Impala Arrow row-batch converter can produce for the JNI writer.
  private static final Set<DataTypeRoot> CONVERTER_COLUMN_TYPES = ImmutableSet.of(
      DataTypeRoot.BOOLEAN, DataTypeRoot.TINYINT, DataTypeRoot.SMALLINT,
      DataTypeRoot.INTEGER, DataTypeRoot.BIGINT, DataTypeRoot.FLOAT,
      DataTypeRoot.DOUBLE, DataTypeRoot.DECIMAL, DataTypeRoot.CHAR,
      DataTypeRoot.VARCHAR, DataTypeRoot.BINARY, DataTypeRoot.VARBINARY,
      DataTypeRoot.DATE, DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE,
      DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);

  // Timestamp precisions supported by the converter.
  private static final Set<Integer> SUPPORTED_TIMESTAMP_PRECISIONS =
      ImmutableSet.of(0, 3, 6, 9);

  /**
   * Returns the FileStoreTable behind 'table', or null if 'table' is not a
   * FileStoreTable.
   */
  public static FileStoreTable getFileStoreTable(FePaimonTable table) {
    Table apiTable = table.getPaimonApiTable();
    return apiTable instanceof FileStoreTable ? (FileStoreTable) apiTable : null;
  }

  /**
   * Returns null if Impala can write into 'table' with the JNI writer, otherwise the
   * reason why it cannot.
   */
  public static String getUnsupportedWriteReason(FileStoreTable table) {
    return getUnsupportedJniWriteReason(table, TPaimonCrossPartitionInsertMode.OFF);
  }

  public static String getUnsupportedWriteReason(FileStoreTable table,
      TPaimonCrossPartitionInsertMode crossPartitionInsertMode) {
    return getUnsupportedJniWriteReason(table, crossPartitionInsertMode);
  }

  /**
   * Returns null if the JNI writer can write 'table', otherwise the reason why it
   * cannot. JNI uses Java BatchTableWrite (broader bucket modes, including
   * HASH_DYNAMIC with a single HashBucketAssigner) but still needs the Impala Arrow
   * converter for row materialization.
   */
  public static String getUnsupportedJniWriteReason(FileStoreTable table) {
    return getUnsupportedJniWriteReason(table, TPaimonCrossPartitionInsertMode.OFF);
  }

  /**
   * Returns null if the statements that rewrite or delete rows (UPDATE, DELETE, MERGE
   * and OPTIMIZE) can change 'table', otherwise the reason why they cannot.
   *
   * <p>With 'changelog-producer' = 'input' the changelog is the input of the writer.
   * INSERT supplies only +I records, which is the documented contract of that mode. A
   * row-level statement would have to write -U/+U and -D records for the changelog to
   * stay complete, so those statements are rejected.
   */
  public static String getUnsupportedChangelogProducerForRewriteReason(
      FileStoreTable table) {
    if (table.coreOptions().changelogProducer() == ChangelogProducer.INPUT) {
      return String.format("'%s' = '%s' is not supported",
          CoreOptions.CHANGELOG_PRODUCER.key(), ChangelogProducer.INPUT);
    }
    return null;
  }

  public static String getUnsupportedJniWriteReason(FileStoreTable table,
      TPaimonCrossPartitionInsertMode crossPartitionInsertMode) {
    if (crossPartitionInsertMode == null) {
      crossPartitionInsertMode = TPaimonCrossPartitionInsertMode.OFF;
    }
    BucketMode bucketMode = table.bucketMode();
    if (bucketMode == BucketMode.POSTPONE_MODE) {
      return String.format("bucket mode %s is not supported by the JNI writer",
          bucketMode);
    }
    if (bucketMode == BucketMode.KEY_DYNAMIC) {
      if (crossPartitionInsertMode == TPaimonCrossPartitionInsertMode.OFF) {
        return String.format("bucket mode %s is not supported by the JNI writer",
            bucketMode);
      }
      String reason = getUnsupportedCrossPartitionInsertReason(table);
      if (reason != null) return reason;
    }
    return getUnsupportedConverterColumnReason(table);
  }

  /**
   * Cross-partition upsert when the primary key does not contain every partition key.
   */
  public static boolean isCrossPartitionUpsert(FileStoreTable table) {
    if (table.partitionKeys().isEmpty()) return false;
    if (table.primaryKeys().isEmpty()) return false;
    return !table.primaryKeys().containsAll(table.partitionKeys());
  }

  /**
   * Returns null when INSERT OVERWRITE is allowed on {@code table}, otherwise a short
   * reason (plan 20 will lift this for scoped overwrite with out-of-scope key conflicts).
   */
  public static String getUnsupportedCrossPartitionOverwriteReason(FileStoreTable table) {
    return getUnsupportedCrossPartitionOverwriteReason(
        table, null, TPaimonCrossPartitionInsertMode.OFF);
  }

  /**
   * @param overwriteSpec non-null when checking an INSERT OVERWRITE statement
   */
  public static String getUnsupportedCrossPartitionOverwriteReason(FileStoreTable table,
      PaimonOverwriteSpec overwriteSpec,
      TPaimonCrossPartitionInsertMode crossPartitionInsertMode) {
    if (!isCrossPartitionUpsert(table)) return null;
    if (overwriteSpec == null || !overwriteSpec.isOverwrite()) return null;
    if (crossPartitionInsertMode != null
        && crossPartitionInsertMode != TPaimonCrossPartitionInsertMode.OFF) {
      String tableOptionReason = getUnsupportedCrossPartitionTableOptionReason(table);
      if (tableOptionReason != null) return tableOptionReason;
    }
    if (overwriteSpec.getScope() == PaimonOverwriteSpec.Scope.WHOLE_TABLE) {
      return null;
    }
    if (overwriteSpec.getScope() == PaimonOverwriteSpec.Scope.STATIC_PARTITION) {
      return null;
    }
    if (overwriteSpec.getScope() == PaimonOverwriteSpec.Scope.DYNAMIC_PARTITION) {
      return null;
    }
    return "cross-partition primary-key tables do not support INSERT OVERWRITE";
  }

  /**
   * Returns null when KEY_DYNAMIC inserts are allowed with
   * {@code PAIMON_CROSS_PARTITION_INSERT_MODE=SINGLE}, otherwise a short reason.
   */
  public static String getUnsupportedCrossPartitionInsertReason(FileStoreTable table) {
    if (!isCrossPartitionUpsert(table)) {
      return "table is not a cross-partition primary-key table";
    }
    return getUnsupportedCrossPartitionTableOptionReason(table);
  }

  /**
   * Returns null when cross-partition KEY_DYNAMIC table options are supported for writes.
   */
  private static String getUnsupportedCrossPartitionTableOptionReason(
      FileStoreTable table) {
    CoreOptions options = table.coreOptions();
    if (options.mergeEngine() != MergeEngine.DEDUPLICATE) {
      return String.format("cross-partition insert requires '%s' = '%s'",
          CoreOptions.MERGE_ENGINE.key(), MergeEngine.DEDUPLICATE);
    }
    java.time.Duration indexTtl = options.crossPartitionUpsertIndexTtl();
    if (indexTtl != null && !indexTtl.isZero()) {
      return String.format("'%s' is not supported",
          CoreOptions.CROSS_PARTITION_UPSERT_INDEX_TTL.key());
    }
    return null;
  }

  /**
   * Returns null if the Impala Arrow row-batch converter can materialize every
   * column of {@code table}, otherwise a short reason string.
   */
  public static String getUnsupportedConverterColumnReason(FileStoreTable table) {
    for (DataField field : table.rowType().getFields()) {
      DataTypeRoot root = field.type().getTypeRoot();
      if (!CONVERTER_COLUMN_TYPES.contains(root)) {
        return String.format("column '%s' has unsupported type %s", field.name(),
            field.type());
      }
      int precision = getTimestampPrecision(field);
      if (precision >= 0 && !SUPPORTED_TIMESTAMP_PRECISIONS.contains(precision)) {
        return String.format("column '%s' has unsupported type %s, only timestamp " +
            "precisions 0, 3, 6 and 9 are supported", field.name(), field.type());
      }
    }
    return null;
  }

  /**
   * Returns the precision of a TIMESTAMP or TIMESTAMP_LTZ field, -1 for other types.
   */
  public static int getTimestampPrecision(DataField field) {
    DataType type = field.type();
    if (type instanceof TimestampType) return ((TimestampType) type).getPrecision();
    if (type instanceof LocalZonedTimestampType) {
      return ((LocalZonedTimestampType) type).getPrecision();
    }
    return -1;
  }

  /**
   * Returns true if the writers run with 'write-only' = true, i.e. without
   * compaction. Primary-key tables whose readers depend on compaction (deletion
   * vectors, lookup or full-compaction changelog producers) are written with
   * compaction enabled, unless 'write-only' is explicitly enabled on the table.
   */
  public static boolean useWriteOnly(FileStoreTable table) {
    CoreOptions options = table.coreOptions();
    if (options.writeOnly()) return true;
    if (table.primaryKeys().isEmpty()) return true;
    ChangelogProducer producer = options.changelogProducer();
    return !options.deletionVectorsEnabled()
        && producer != ChangelogProducer.LOOKUP
        && producer != ChangelogProducer.FULL_COMPACTION;
  }

  /**
   * True when cross-partition KEY_DYNAMIC inserts use the Spark-aligned distributed plan
   * (trimmed-PK shuffle, global index assign, partition+assigned-bucket shuffle).
   */
  public static boolean usesDistributedCrossPartitionInsert(FileStoreTable table,
      TPaimonCrossPartitionInsertMode mode) {
    return mode == TPaimonCrossPartitionInsertMode.DISTRIBUTED
        && table.bucketMode() == BucketMode.KEY_DYNAMIC
        && isCrossPartitionUpsert(table);
  }

  /**
   * Hash-partition expressions for shuffle stage 1 (trimmed primary keys only).
   */
  /**
   * Hash-partition expressions for DISTRIBUTED shuffle stage 2 (partition keys + assigned
   * dynamic bucket from {@link PaimonCrossPartitionInsertPlanner#ASSIGNED_BUCKET_SLOT_LABEL}).
   */
  public static List<Expr> getPartitionAndAssignedBucketShuffleExprs(InsertStmt insertStmt,
      Analyzer analyzer, TupleDescriptor rowTuple) throws ImpalaException {
    List<Expr> result = new ArrayList<>(insertStmt.getPartitionKeyExprs());
    SlotDescriptor bucketSlot =
        PaimonCrossPartitionInsertPlanner.findCrossPartitionAssignedBucketSlot(rowTuple);
    Preconditions.checkNotNull(bucketSlot, "missing %s slot on cross-partition insert row",
        PaimonCrossPartitionInsertPlanner.ASSIGNED_BUCKET_SLOT_LABEL);
    SlotRef bucketRef = new SlotRef(bucketSlot);
    bucketRef.analyze(analyzer);
    result.add(bucketRef);
    return result;
  }

  public static List<Expr> getTrimmedPrimaryKeyShuffleExprs(FeTable table,
      List<Expr> partitionKeyExprs, List<Expr> resultExprs, FileStoreTable paimonTable) {
    List<Expr> result = new ArrayList<>();
    int numClusteringCols = table.getNumClusteringCols();
    for (String key : paimonTable.schema().trimmedPrimaryKeys()) {
      Column col = table.getColumn(key.toLowerCase());
      Preconditions.checkNotNull(col, "trimmed PK column %s", key);
      if (col.getPosition() < numClusteringCols) {
        result.add(partitionKeyExprs.get(col.getPosition()));
      } else {
        result.add(resultExprs.get(col.getPosition() - numClusteringCols));
      }
    }
    return result;
  }

  public static TPaimonCrossPartitionInsertMode getCrossPartitionInsertMode(
      TQueryOptions queryOptions) {
    if (queryOptions != null && queryOptions.isSetPaimon_cross_partition_insert_mode()) {
      return queryOptions.getPaimon_cross_partition_insert_mode();
    }
    return TPaimonCrossPartitionInsertMode.OFF;
  }

  public static boolean requiresSingleWriter(FileStoreTable table) {
    return requiresSingleWriter(table, TPaimonCrossPartitionInsertMode.OFF);
  }

  public static boolean requiresSingleWriter(FileStoreTable table,
      TPaimonCrossPartitionInsertMode crossPartitionInsertMode) {
    if (crossPartitionInsertMode == null) {
      crossPartitionInsertMode = TPaimonCrossPartitionInsertMode.OFF;
    }
    if (table.bucketMode() == BucketMode.HASH_DYNAMIC) return true;
    if (table.bucketMode() == BucketMode.KEY_DYNAMIC) {
      return crossPartitionInsertMode == TPaimonCrossPartitionInsertMode.SINGLE;
    }
    return !useWriteOnly(table);
  }

  /**
   * Returns the names of the bucket key fields of a fixed bucket table, in the order
   * Paimon computes the bucket hash.
   */
  public static List<String> getBucketKeys(FileStoreTable table) {
    Preconditions.checkState(table.bucketMode() == BucketMode.HASH_FIXED);
    return new ArrayList<>(table.schema().bucketKeys());
  }

  /**
   * Returns the options passed to the writers.
   */
  public static Map<String, String> getWriteOptions(FileStoreTable table) {
    return getWriteOptions(table, PaimonOverwriteSpec.insert());
  }

  public static Map<String, String> getWriteOptions(FileStoreTable table,
      PaimonOverwriteSpec overwriteSpec) {
    Map<String, String> options = new HashMap<>(table.options());
    if (overwriteSpec.isOverwrite()) {
      options.put(CoreOptions.WRITE_ONLY.key(), "true");
      if (overwriteSpec.getScope() == PaimonOverwriteSpec.Scope.DYNAMIC_PARTITION) {
        options.put(CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "true");
      } else {
        options.put(CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "false");
      }
    } else {
      options.put(CoreOptions.WRITE_ONLY.key(), Boolean.toString(useWriteOnly(table)));
    }
    return options;
  }

  /**
   * Returns shuffle expressions for fixed-bucket Paimon tables so rows of the same
   * primary key reach the same writer. 'rowExprs' must list values in Hive column order
   * (non-clustering columns first, then partition columns), matching INSERT/UPDATE plans.
   */
  public static List<Expr> buildFixedBucketShuffleExprs(FeTable table,
      List<Expr> partitionKeyExprs, List<Expr> rowExprs) {
    if (!(table instanceof FePaimonTable)) return Collections.emptyList();
    FileStoreTable paimonTable = getFileStoreTable((FePaimonTable) table);
    if (paimonTable == null
        || paimonTable.bucketMode() != BucketMode.HASH_FIXED) {
      return Collections.emptyList();
    }
    List<Expr> result = new ArrayList<>(partitionKeyExprs);
    int numClusteringCols = table.getNumClusteringCols();
    for (String key : getBucketKeys(paimonTable)) {
      Column col = table.getColumn(key.toLowerCase());
      Preconditions.checkNotNull(col);
      result.add(col.getPosition() < numClusteringCols
          ? partitionKeyExprs.get(col.getPosition())
          : rowExprs.get(col.getPosition() - numClusteringCols));
    }
    return result;
  }
}

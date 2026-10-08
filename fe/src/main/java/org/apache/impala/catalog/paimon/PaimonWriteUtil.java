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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.ChangelogProducer;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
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
 * Helpers describing how Impala writes into a Paimon table with the native
 * (paimon-cpp) table sink.
 */
public class PaimonWriteUtil {
  // Paimon types that paimon-cpp can convert from a partition value string.
  private static final Set<DataTypeRoot> SUPPORTED_PARTITION_TYPES = ImmutableSet.of(
      DataTypeRoot.BOOLEAN, DataTypeRoot.TINYINT, DataTypeRoot.SMALLINT,
      DataTypeRoot.INTEGER, DataTypeRoot.BIGINT, DataTypeRoot.CHAR,
      DataTypeRoot.VARCHAR, DataTypeRoot.DATE);

  // Paimon column types that the native table sink can write.
  private static final Set<DataTypeRoot> SUPPORTED_COLUMN_TYPES = ImmutableSet.of(
      DataTypeRoot.BOOLEAN, DataTypeRoot.TINYINT, DataTypeRoot.SMALLINT,
      DataTypeRoot.INTEGER, DataTypeRoot.BIGINT, DataTypeRoot.FLOAT,
      DataTypeRoot.DOUBLE, DataTypeRoot.DECIMAL, DataTypeRoot.CHAR,
      DataTypeRoot.VARCHAR, DataTypeRoot.BINARY, DataTypeRoot.VARBINARY,
      DataTypeRoot.DATE, DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE,
      DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);

  // Timestamp precisions supported by paimon-cpp.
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
   * Returns null if Impala can write into 'table', otherwise the reason why it cannot.
   */
  public static String getUnsupportedWriteReason(FileStoreTable table) {
    BucketMode bucketMode = table.bucketMode();
    if (bucketMode != BucketMode.HASH_FIXED && bucketMode != BucketMode.BUCKET_UNAWARE) {
      return String.format("bucket mode %s is not supported, only fixed bucket " +
          "('bucket' > 0) and unaware bucket ('bucket' = -1 without primary key) " +
          "tables are supported", bucketMode);
    }
    CoreOptions options = table.coreOptions();
    if (options.changelogProducer() == ChangelogProducer.INPUT) {
      return String.format("'%s' = '%s' is not supported",
          CoreOptions.CHANGELOG_PRODUCER.key(), ChangelogProducer.INPUT);
    }
    if (bucketMode == BucketMode.HASH_FIXED
        && options.bucketFunctionType() != CoreOptions.BucketFunctionType.DEFAULT) {
      return String.format("'%s' = '%s' is not supported",
          CoreOptions.BUCKET_FUNCTION_TYPE.key(), options.bucketFunctionType().name());
    }
    for (DataField field : table.rowType().getFields()) {
      String reason = getUnsupportedTypeReason(field.name(), field.type());
      if (reason != null) return reason;
    }
    for (String key : table.partitionKeys()) {
      DataField field = table.rowType().getField(key);
      if (!SUPPORTED_PARTITION_TYPES.contains(field.type().getTypeRoot())) {
        return String.format("partition column '%s' has unsupported type %s",
            field.name(), field.type());
      }
    }
    return null;
  }

  /**
   * Returns null if the native sink can write values of 'type' into column 'column',
   * otherwise the reason why it cannot. Nested types are checked recursively.
   */
  private static String getUnsupportedTypeReason(String column, DataType type) {
    if (type instanceof ArrayType) {
      return getUnsupportedTypeReason(column, ((ArrayType) type).getElementType());
    }
    if (type instanceof MapType) {
      MapType mapType = (MapType) type;
      // paimon-cpp writes maps as Arrow maps, which do not allow NULL keys.
      if (mapType.getKeyType().isNullable()) {
        return String.format("column '%s' has type %s with nullable map keys",
            column, type);
      }
      String reason = getUnsupportedTypeReason(column, mapType.getKeyType());
      if (reason != null) return reason;
      return getUnsupportedTypeReason(column, mapType.getValueType());
    }
    if (type instanceof RowType) {
      for (DataField field : ((RowType) type).getFields()) {
        String reason = getUnsupportedTypeReason(column, field.type());
        if (reason != null) return reason;
      }
      return null;
    }
    if (!SUPPORTED_COLUMN_TYPES.contains(type.getTypeRoot())) {
      return String.format("column '%s' has unsupported type %s", column, type);
    }
    int precision = getTimestampPrecision(type);
    if (precision >= 0 && !SUPPORTED_TIMESTAMP_PRECISIONS.contains(precision)) {
      return String.format("column '%s' has unsupported type %s, only timestamp " +
          "precisions 0, 3, 6 and 9 are supported", column, type);
    }
    return null;
  }

  /**
   * Returns the precision of a TIMESTAMP or TIMESTAMP_LTZ field, -1 for other types.
   */
  public static int getTimestampPrecision(DataField field) {
    return getTimestampPrecision(field.type());
  }

  /**
   * Returns the precision of a TIMESTAMP or TIMESTAMP_LTZ type, -1 for other types.
   */
  public static int getTimestampPrecision(DataType type) {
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
   * Returns true if all rows must be written by a single writer instance. Writers
   * that compact must own their buckets exclusively, and without an exact bucket
   * function in Impala, a single writer is the only way to guarantee that.
   */
  public static boolean requiresSingleWriter(FileStoreTable table) {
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
   * Returns the options passed to the paimon-cpp writers.
   */
  public static Map<String, String> getWriteOptions(FileStoreTable table) {
    Map<String, String> options = new HashMap<>(table.options());
    options.put(CoreOptions.WRITE_ONLY.key(), Boolean.toString(useWriteOnly(table)));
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

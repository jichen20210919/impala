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

package org.apache.impala.util.paimon;

import com.google.common.base.Preconditions;
import com.google.common.collect.Sets;

import org.apache.impala.thrift.TColumnValue;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.predicate.CompareUtils;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.stats.SimpleStatsEvolutions;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.PushDownUtils;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TinyIntType;

import java.util.List;
import java.util.Set;

/**
 * Computes global MIN/MAX from {@link DataSplit} file stats, mirroring Spark's
 * LocalAggregator Min/Max evaluators for append-only Paimon tables.
 */
public final class PaimonStatsAggregator {
  private PaimonStatsAggregator() {}

  /**
   * True when every split is a raw-convertible {@link DataSplit} with min/max stats
   * for all requested column names.
   */
  public static boolean splitsSupportMinMax(
      List<Split> splits, Set<String> columnNames) {
    if (columnNames == null || columnNames.isEmpty()) return false;
    if (splits == null || splits.isEmpty()) return true;
    for (Split split : splits) {
      if (!(split instanceof DataSplit)) return false;
      if (!PushDownUtils.minmaxAvailable((DataSplit) split, columnNames)) {
        return false;
      }
    }
    return true;
  }

  /**
   * Aggregate MIN or MAX for {@code field} across all data splits. Returns null when
   * every split reports a null bound (all-null column or empty).
   */
  public static Object aggregateMinMax(FileStoreTable table, List<Split> splits,
      DataField field, boolean isMin) {
    Preconditions.checkNotNull(table);
    Preconditions.checkNotNull(field);
    if (splits == null || splits.isEmpty()) return null;
    SchemaManager schemaManager = table.schemaManager();
    SimpleStatsEvolutions evolutions = new SimpleStatsEvolutions(
        sid -> schemaManager.schema(sid).fields(), table.schema().id());
    int index = table.rowType().getFieldIndex(field.name());
    Preconditions.checkState(index >= 0, "Unknown field %s", field.name());
    Object result = null;
    DataType type = field.type();
    for (Split split : splits) {
      Preconditions.checkState(split instanceof DataSplit);
      DataSplit dataSplit = (DataSplit) split;
      Object bound = isMin ? dataSplit.minValue(index, field, evolutions) :
          dataSplit.maxValue(index, field, evolutions);
      if (bound == null) continue;
      if (result == null) {
        result = bound;
      } else if (isMin) {
        if (CompareUtils.compareLiteral(type, result, bound) > 0) result = bound;
      } else {
        if (CompareUtils.compareLiteral(type, result, bound) < 0) result = bound;
      }
    }
    return result;
  }

  /**
   * Convert a Paimon stats literal into a thrift column value for the supported
   * {@link PushDownUtils#minmaxAvailable} types. Returns an empty TColumnValue for null.
   */
  public static TColumnValue toColumnValue(Object value, DataType type) {
    TColumnValue col = new TColumnValue();
    if (value == null) return col;
    if (type instanceof BooleanType) {
      col.setBool_val((Boolean) value);
    } else if (type instanceof TinyIntType) {
      col.setByte_val(((Number) value).byteValue());
    } else if (type instanceof SmallIntType) {
      col.setShort_val(((Number) value).shortValue());
    } else if (type instanceof IntType) {
      col.setInt_val(((Number) value).intValue());
    } else if (type instanceof BigIntType) {
      col.setLong_val(((Number) value).longValue());
    } else if (type instanceof FloatType) {
      // TColumnValue has no float field; store as double.
      col.setDouble_val(((Number) value).doubleValue());
    } else if (type instanceof DoubleType) {
      col.setDouble_val(((Number) value).doubleValue());
    } else if (type instanceof DateType) {
      col.setDate_val(((Number) value).intValue());
    } else {
      throw new IllegalArgumentException(
          "Unsupported Paimon min/max type for thrift conversion: " + type);
    }
    // Timestamp is intentionally unsupported (PushDownUtils.minmaxAvailable).
    Preconditions.checkState(!(value instanceof Timestamp));
    return col;
  }

  /** Column names that need stats for the given set of field names. */
  public static Set<String> columnNameSet(Iterable<String> names) {
    return Sets.newHashSet(names);
  }
}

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
import com.google.common.collect.Lists;

import org.apache.impala.thrift.TColumnValue;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.types.VarCharType;

import java.util.Collections;
import java.util.List;

/**
 * Helpers for stamping partition and bucket metadata onto {@code TPaimonSplit} for
 * runtime filter pruning.
 */
public final class PaimonSplitMetadata {
  private PaimonSplitMetadata() {}

  /**
   * Partition key values for a DataSplit in partition-key order, or empty when the
   * split is not a DataSplit or the table is unpartitioned.
   */
  public static List<TColumnValue> partitionValues(Table table, Split split) {
    Preconditions.checkNotNull(table);
    if (!(split instanceof DataSplit)) return Collections.emptyList();
    List<String> partKeys = table.partitionKeys();
    if (partKeys == null || partKeys.isEmpty()) return Collections.emptyList();
    DataSplit dataSplit = (DataSplit) split;
    BinaryRow partition = dataSplit.partition();
    RowType partitionType = table.rowType().project(partKeys);
    List<TColumnValue> values = Lists.newArrayListWithCapacity(partKeys.size());
    for (int i = 0; i < partitionType.getFieldCount(); ++i) {
      DataField field = partitionType.getFields().get(i);
      Object lit = null;
      if (!partition.isNullAt(i)) {
        InternalRow.FieldGetter getter =
            InternalRow.createFieldGetter(field.type(), i);
        lit = getter.getFieldOrNull(partition);
      }
      values.add(toColumnValue(lit, field.type()));
    }
    return values;
  }

  /** Bucket id for a DataSplit, or null when not available. */
  public static Integer bucketId(Split split) {
    if (!(split instanceof DataSplit)) return null;
    return ((DataSplit) split).bucket();
  }

  /**
   * Absolute path of the sole data file in a DataSplit, or null when the split is not a
   * DataSplit or has zero/multiple files.
   */
  public static String inputFileName(Split split) {
    if (!(split instanceof DataSplit)) return null;
    DataSplit dataSplit = (DataSplit) split;
    if (dataSplit.dataFiles() == null || dataSplit.dataFiles().size() != 1) {
      return null;
    }
    org.apache.paimon.io.DataFileMeta file = dataSplit.dataFiles().get(0);
    if (file.externalPath().isPresent()) return file.externalPath().get();
    String bucketPath = dataSplit.bucketPath();
    if (bucketPath == null || bucketPath.isEmpty()) return file.fileName();
    if (bucketPath.endsWith("/")) return bucketPath + file.fileName();
    return bucketPath + "/" + file.fileName();
  }

  /**
   * Convert a Paimon literal to thrift. Supports the numeric/date/boolean family used
   * for MIN/MAX metadata plus STRING/CHAR/VARCHAR for partition keys.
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
      col.setDouble_val(((Number) value).doubleValue());
    } else if (type instanceof DoubleType) {
      col.setDouble_val(((Number) value).doubleValue());
    } else if (type instanceof DateType) {
      col.setDate_val(((Number) value).intValue());
    } else if (type instanceof CharType || type instanceof VarCharType
        || type.getTypeRoot().getFamilies().contains(DataTypeFamily.CHARACTER_STRING)) {
      if (value instanceof BinaryString) {
        col.setString_val(((BinaryString) value).toString());
      } else {
        col.setString_val(value.toString());
      }
    } else {
      // Best-effort string form for uncommon partition types.
      col.setString_val(value.toString());
    }
    return col;
  }
}

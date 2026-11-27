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

import org.apache.commons.lang3.SerializationUtils;
import org.apache.impala.common.JniUtil;
import org.apache.impala.thrift.TColumnValue;
import org.apache.impala.thrift.TPaimonColumnValueList;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.bucket.BucketFunction;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.RowType;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.util.Set;

/**
 * Maps IN_LIST runtime-filter values on a fixed-bucket key to the set of bucket ids
 * that can contain those values. Called from the backend via JNI.
 */
public final class PaimonBucketPruner {
  private static final TBinaryProtocol.Factory PROTOCOL = new TBinaryProtocol.Factory();

  private PaimonBucketPruner() {}

  /**
   * Returns the distinct bucket ids for the thrift-serialized
   * {@link TPaimonColumnValueList} given a Java-serialized Paimon {@link Table} and the
   * single bucket-key field index.
   */
  public static int[] allowedBuckets(byte[] tableObj, int bucketKeyFieldIndex,
      int numBuckets, byte[] valuesThrift) throws Exception {
    Preconditions.checkNotNull(tableObj);
    Preconditions.checkArgument(numBuckets > 0);
    Table table = SerializationUtils.deserialize(tableObj);
    RowType rowType = table.rowType();
    Preconditions.checkArgument(
        bucketKeyFieldIndex >= 0 && bucketKeyFieldIndex < rowType.getFieldCount());
    DataField field = rowType.getFields().get(bucketKeyFieldIndex);
    RowType bucketKeyType = RowType.of(field.type());
    BucketFunction bucketFn =
        BucketFunction.create(CoreOptions.fromMap(table.options()), bucketKeyType);
    TPaimonColumnValueList valueList = new TPaimonColumnValueList();
    JniUtil.deserializeThrift(PROTOCOL, valueList, valuesThrift);
    Set<Integer> buckets = Sets.newHashSet();
    InternalRowSerializer serializer = new InternalRowSerializer(bucketKeyType);
    if (valueList.isSetValues()) {
      for (TColumnValue value : valueList.getValues()) {
        GenericRow row = new GenericRow(1);
        if (!setField(row, 0, field.type(), value)) continue;
        BinaryRow binary = serializer.toBinaryRow(row);
        buckets.add(bucketFn.bucket(binary, numBuckets));
      }
    }
    int[] result = new int[buckets.size()];
    int i = 0;
    for (Integer b : buckets) result[i++] = b;
    return result;
  }

  private static boolean setField(
      GenericRow row, int index, DataType type, TColumnValue value) {
    if (value == null || !isSet(value)) {
      row.setField(index, null);
      return true;
    }
    if (type.getTypeRoot().getFamilies().contains(DataTypeFamily.INTEGER_NUMERIC)) {
      if (value.isSetLong_val()) {
        row.setField(index, value.getLong_val());
      } else if (value.isSetInt_val()) {
        row.setField(index, value.getInt_val());
      } else if (value.isSetShort_val()) {
        row.setField(index, (int) value.getShort_val());
      } else if (value.isSetByte_val()) {
        row.setField(index, (int) value.getByte_val());
      } else {
        return false;
      }
      return true;
    }
    if (type.getTypeRoot().getFamilies().contains(DataTypeFamily.CHARACTER_STRING)) {
      if (!value.isSetString_val()) return false;
      row.setField(index, BinaryString.fromString(value.getString_val()));
      return true;
    }
    if (type instanceof org.apache.paimon.types.BooleanType) {
      if (!value.isSetBool_val()) return false;
      row.setField(index, value.isBool_val());
      return true;
    }
    if (type instanceof org.apache.paimon.types.DoubleType
        || type instanceof org.apache.paimon.types.FloatType) {
      if (!value.isSetDouble_val()) return false;
      row.setField(index, value.getDouble_val());
      return true;
    }
    if (type instanceof org.apache.paimon.types.DateType) {
      if (!value.isSetDate_val()) return false;
      row.setField(index, value.getDate_val());
      return true;
    }
    return false;
  }

  private static boolean isSet(TColumnValue value) {
    return value.isSetBool_val() || value.isSetByte_val() || value.isSetShort_val()
        || value.isSetInt_val() || value.isSetLong_val() || value.isSetDouble_val()
        || value.isSetString_val() || value.isSetBinary_val() || value.isSetDate_val();
  }
}

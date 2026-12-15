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

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.RowType;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/** Partition scope checks for cross-partition PK INSERT OVERWRITE (plan 20). */
public final class PaimonCrossPartitionOverwriteScope {
  private PaimonCrossPartitionOverwriteScope() {}

  public static boolean partitionsEqual(Map<String, String> left,
      Map<String, String> right) {
    return left.equals(right);
  }

  /** Stable string for tracking which partitions appear in dynamic overwrite input. */
  public static String partitionFingerprint(FileStoreTable table,
      Map<String, String> partitionValues) {
    return table.partitionKeys().stream()
        .map(key -> key + "=" + partitionValues.getOrDefault(key, ""))
        .collect(Collectors.joining("/"));
  }

  public static boolean partitionsMatchScope(Map<String, String> partitionValues,
      Map<String, String> staticOverwriteScope) {
    if (staticOverwriteScope == null || staticOverwriteScope.isEmpty()) return false;
    for (Map.Entry<String, String> entry : staticOverwriteScope.entrySet()) {
      if (!Objects.equals(partitionValues.get(entry.getKey()), entry.getValue())) {
        return false;
      }
    }
    return true;
  }

  public static Map<String, String> partitionValuesFromRow(FileStoreTable table,
      InternalRow row, RowType rowType) {
    List<String> partitionKeys = table.partitionKeys();
    Map<String, String> result = new LinkedHashMap<>();
    for (String key : partitionKeys) {
      int idx = rowType.getFieldIndex(key);
      if (idx < 0 || row.isNullAt(idx)) continue;
      InternalRow.FieldGetter getter =
          InternalRow.createFieldGetter(rowType.getFields().get(idx).type(), idx);
      result.put(key, Objects.toString(getter.getFieldOrNull(row), ""));
    }
    return result;
  }

  public static String trimmedPrimaryKeyString(FileStoreTable table, InternalRow row,
      RowType rowType) {
    StringBuilder sb = new StringBuilder();
    String sep = "";
    for (String key : table.schema().trimmedPrimaryKeys()) {
      int idx = rowType.getFieldIndex(key);
      sb.append(sep);
      sep = "\u0000";
      if (idx < 0 || row.isNullAt(idx)) {
        sb.append("");
        continue;
      }
      InternalRow.FieldGetter getter =
          InternalRow.createFieldGetter(rowType.getFields().get(idx).type(), idx);
      sb.append(Objects.toString(getter.getFieldOrNull(row), ""));
    }
    return sb.toString();
  }
}
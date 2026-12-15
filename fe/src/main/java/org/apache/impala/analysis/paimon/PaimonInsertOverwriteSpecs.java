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

import org.apache.impala.analysis.InsertStmt;
import org.apache.impala.analysis.PartitionKeyValue;
import org.apache.impala.catalog.paimon.PaimonOverwriteSpec;
import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.paimon.table.FileStoreTable;

import java.util.HashMap;
import java.util.Map;

/** Resolves {@link PaimonOverwriteSpec} for analyzed Paimon INSERT statements. */
public final class PaimonInsertOverwriteSpecs {
  private PaimonInsertOverwriteSpecs() {}

  public static PaimonOverwriteSpec resolve(InsertStmt insertStmt, FileStoreTable table) {
    if (!insertStmt.isOverwrite()) return PaimonOverwriteSpec.insert();
    Map<String, String> staticPartition = resolveStaticOverwritePartition(insertStmt, table);
    if (staticPartition != null) {
      return PaimonOverwriteSpec.fromFinalizeParams(true, staticPartition);
    }
    // Cross-partition PK: no PARTITION clause is whole-table; a dynamic clause is
    // scoped dynamic overwrite (plan 20).
    if (PaimonWriteUtil.isCrossPartitionUpsert(table)
        && insertStmt.getPartitionKeyValues() == null) {
      return PaimonOverwriteSpec.fromFinalizeParams(true, new HashMap<>());
    }
    return PaimonOverwriteSpec.fromFinalizeParams(true, null);
  }

  /**
   * Mirrors catalog finalize: empty map for an unpartitioned table, partition spec when all
   * partition keys are static, or null for dynamic partition overwrite.
   */
  public static Map<String, String> resolveStaticOverwritePartition(InsertStmt insertStmt,
      FileStoreTable paimonTable) {
    if (paimonTable.partitionKeys().isEmpty()) return new HashMap<>();
    if (!insertStmt.isStaticPartitionTarget()) return null;
    String defaultName = paimonTable.coreOptions().partitionDefaultName();
    Map<String, String> result = new HashMap<>();
    for (PartitionKeyValue pkv : insertStmt.getPartitionKeyValues()) {
      String key = null;
      for (String partitionKey : paimonTable.partitionKeys()) {
        if (partitionKey.equalsIgnoreCase(pkv.getColName())) key = partitionKey;
      }
      Preconditions.checkNotNull(key);
      result.put(key, PartitionKeyValue.getPartitionKeyValueString(
          pkv.getLiteralValue(), defaultName));
    }
    return result;
  }
}
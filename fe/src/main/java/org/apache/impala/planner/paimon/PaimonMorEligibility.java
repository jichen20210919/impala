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

package org.apache.impala.planner.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Phase M1 gates for Impala-native MOR (dedup-only). A null return means the
 * split set may use {@code PaimonMorScanNode} under {@code PAIMON_SCAN_TYPE=NATIVE_MOR}.
 * {@code AUTO} still routes eligible MOR to paimon-cpp/JNI until differential
 * harness coverage; use {@link #nativeMorPendingReason()} in AUTO logs.
 *
 * Physical DVs must be applied inside each ordered run before merge (see BE
 * {@code PaimonDedupMergeFunction}).
 */
public final class PaimonMorEligibility {
  public static final String NATIVE_MOR_PENDING = "native-mor-pending";

  private PaimonMorEligibility() {}

  /** AUTO log reason while MOR execution still falls back to paimon-cpp/JNI. */
  public static String nativeMorPendingReason() { return NATIVE_MOR_PENDING; }

  /**
   * Null when the table/splits look like dedup-only Parquet MOR candidates.
   * Non-null is a short ineligibility reason (merge engine, format, raw, etc.).
   */
  public static String ineligibleReason(DataTable table, List<PaimonSplit> splits) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    if (table.primaryKeys() == null || table.primaryKeys().isEmpty()) {
      return "not-primary-key";
    }
    CoreOptions core = new CoreOptions(options);
    String engine = core.mergeEngine().toString().toLowerCase(Locale.ROOT);
    // Dedup-only for M1; partial-update / aggregation stay on JNI.
    if (!"deduplicate".equals(engine)) return "merge-engine:" + engine;

    String format = core.fileFormatString();
    if (format != null && !format.isEmpty()
        && !"parquet".equalsIgnoreCase(format)) {
      return "format:" + format.toLowerCase(Locale.ROOT);
    }

    if (splits == null || splits.isEmpty()) return "no-splits";
    boolean sawNonRaw = false;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        if (!(split instanceof DataSplit)) return "non-data-split";
        DataSplit dataSplit = (DataSplit) split;
        if (dataSplit.isStreaming()) return "streaming-split";
        if (dataSplit.rawConvertible()) continue;
        sawNonRaw = true;
        String fileReason = ineligibleFilesReason(dataSplit);
        if (fileReason != null) return fileReason;
      }
    }
    if (!sawNonRaw) return "all-raw-convertible";
    return null;
  }

  /**
   * Thin M1 matrix: Parquet-only files with a single schema_id inside each
   * non-raw merge unit. Null when the DataSplit files look eligible.
   */
  static String ineligibleFilesReason(DataSplit dataSplit) {
    if (dataSplit.dataFiles() == null || dataSplit.dataFiles().isEmpty()) {
      return "empty-merge-unit";
    }
    Integer schemaId = null;
    for (org.apache.paimon.io.DataFileMeta meta : dataSplit.dataFiles()) {
      if (meta == null) return "null-data-file";
      String fmt = meta.fileFormat();
      if (fmt != null && !fmt.isEmpty() && !"parquet".equalsIgnoreCase(fmt)) {
        return "format:" + fmt.toLowerCase(Locale.ROOT);
      }
      if (schemaId == null) {
        schemaId = (int) meta.schemaId();
      } else if (schemaId != (int) meta.schemaId()) {
        return "mixed-schema-id";
      }
    }
    return null;
  }
}

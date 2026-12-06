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
 * split set is a candidate for native dedup MOR once run readers are wired.
 * Until {@code PaimonMorScanNode} executes merges, callers must still route to
 * paimon-cpp/JNI; use {@link #nativeMorPendingReason()} in EXPLAIN / logs.
 *
 * Physical DVs must be applied inside each ordered run before merge (see BE
 * {@code PaimonDedupMergeFunction}).
 */
public final class PaimonMorEligibility {
  public static final String NATIVE_MOR_PENDING = "native-mor-pending";

  private PaimonMorEligibility() {}

  /** Reason shown while BE merge is unit-tested but FE/BE scan path is unfinished. */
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
      }
    }
    if (!sawNonRaw) return "all-raw-convertible";
    return null;
  }
}

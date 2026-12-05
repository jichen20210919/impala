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

import com.google.common.collect.ImmutableSet;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Decides whether a Paimon batch scan can use Impala's HDFS columnar readers
 * ({@code HdfsParquetScanner} / {@code HdfsOrcScanner}) under
 * {@code PAIMON_SCAN_TYPE=NATIVE_HDFS} or {@code AUTO}. A null return means
 * eligible. Any other return is a short reason for errors, AUTO fallback, or
 * EXPLAIN.
 *
 * This is separate from {@link PaimonScanRouter}, which only chooses between
 * paimon-cpp and JNI after the HDFS path is declined.
 */
public final class PaimonHdfsEligibility {
  /** Formats Impala HDFS scanners can read with FILE__POSITION for DVs. */
  private static final Set<String> HDFS_FORMATS =
      ImmutableSet.of("parquet", "orc");

  private PaimonHdfsEligibility() {}

  /**
   * Table- and split-level gates for the Impala HDFS path. When {@code splits}
   * is null, only table-level checks run (format, data-evolution, partitions).
   *
   * @param requireUnpartitioned when true, reject tables with partition keys
   *     (legacy Phase 1 gate). Production callers pass false; partition values
   *     are denormalized via {@code FbPaimonSplitMetadata}.
   */
  public static String ineligibleReason(
      DataTable table, List<PaimonSplit> splits, boolean requireUnpartitioned) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();

    if (dataEvolutionEnabled(options)) return "data-evolution";

    if (requireUnpartitioned && table.partitionKeys() != null
        && !table.partitionKeys().isEmpty()) {
      return "partitioned";
    }

    String fileFormat = new CoreOptions(options).fileFormatString();
    String reason = formatReason(fileFormat);
    if (reason != null) return reason;

    return splitReason(splits);
  }

  /**
   * Same as {@link #ineligibleReason(DataTable, List, boolean)} with
   * {@code requireUnpartitioned=false}.
   */
  public static String ineligibleReason(DataTable table, List<PaimonSplit> splits) {
    return ineligibleReason(table, splits, false);
  }

  private static boolean dataEvolutionEnabled(Map<String, String> options) {
    String value = options.get(CoreOptions.DATA_EVOLUTION_ENABLED.key());
    return value != null && Boolean.parseBoolean(value);
  }

  /** Null or empty means the default Parquet format. */
  private static String formatReason(String format) {
    if (format == null || format.isEmpty()) return null;
    String normalized = format.toLowerCase(Locale.ROOT);
    if (HDFS_FORMATS.contains(normalized)) return null;
    return "format:" + normalized;
  }

  private static String splitReason(List<PaimonSplit> splits) {
    if (splits == null) return null;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        String reason = oneSplitReason(split);
        if (reason != null) return reason;
      }
    }
    return null;
  }

  private static String oneSplitReason(Split split) {
    if (split instanceof IndexedSplit) {
      IndexedSplit indexed = (IndexedSplit) split;
      if (indexed.scores() != null && indexed.scores().length > 0) {
        return "index-split:scores";
      }
      return "index-split";
    }
    if (!(split instanceof DataSplit)) return "non-data-split";
    DataSplit dataSplit = (DataSplit) split;
    if (!dataSplit.rawConvertible()) return "not-raw-convertible";
    Optional<List<RawFile>> rawFiles = dataSplit.convertToRawFiles();
    if (!rawFiles.isPresent()) return "not-raw-convertible";
    for (RawFile rawFile : rawFiles.get()) {
      if (rawFile == null) continue;
      String reason = formatReason(rawFile.format());
      if (reason != null) return reason;
    }
    return null;
  }
}

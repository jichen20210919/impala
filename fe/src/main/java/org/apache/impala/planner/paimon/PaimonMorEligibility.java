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
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.Split;

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Dedup-only gates for direct {@code NATIVE_HDFS} MOR. A null return means
 * the splits are Parquet or ORC primary-key dedup merge units. Aggregation,
 * partial-update, and first-row stay parked. {@link #EXECUTION_ENABLED}
 * selects a MOR outcome for a null result. Deletion vectors and ORC are
 * executed only when {@link #DV_ORC_EXECUTION_ENABLED} is set. AUTO does
 * not select those shapes until its own flag is set.
 */
public final class PaimonMorEligibility {
  /**
   * Forced dedup MOR is wired. Eligible dedup returns a MOR outcome.
   */
  public static final boolean EXECUTION_ENABLED = true;

  /**
   * Forced Parquet/ORC dedup may carry a deletion vector, and ORC runs are
   * readable. AUTO does not consult this flag.
   */
  public static final boolean DV_ORC_EXECUTION_ENABLED = true;

  private PaimonMorEligibility() {}

  /**
   * Null when every non-raw split is a Parquet or ORC dedup merge unit with
   * one schema id. A deletion vector is allowed when
   * {@link #DV_ORC_EXECUTION_ENABLED} is set. Non-null is a short reason.
   * Parked engines use the {@code merge-engine:} prefix.
   */
  public static String ineligibleReason(DataTable table, List<PaimonSplit> splits) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    if (table.primaryKeys() == null || table.primaryKeys().isEmpty()) {
      return "not-primary-key";
    }
    String engine = mergeEngine(options);
    if (!"deduplicate".equals(engine)) {
      return "merge-engine:" + engine;
    }
    String format = new CoreOptions(options).fileFormatString();
    String formatReason = formatReason(format);
    if (formatReason != null) return formatReason;
    if (splits == null || splits.isEmpty()) return "no-splits";
    boolean sawAny = false;
    boolean sawNonRaw = false;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        if (!(split instanceof DataSplit)) return "non-data-split";
        DataSplit dataSplit = (DataSplit) split;
        if (dataSplit.isStreaming()) return "streaming-split";
        sawAny = true;
        if (dataSplit.rawConvertible()) continue;
        sawNonRaw = true;
        String fileReason = ineligibleFilesReason(dataSplit);
        if (fileReason != null) return fileReason;
      }
    }
    if (!sawAny) return "no-splits";
    if (!sawNonRaw) return "all-raw-convertible";
    return null;
  }

  /** Lowercase Paimon merge-engine option. Default is deduplicate. */
  public static String mergeEngine(Map<String, String> options) {
    CoreOptions core = new CoreOptions(
        options == null ? Collections.emptyMap() : options);
    String engine = core.mergeEngine().toString().toLowerCase(Locale.ROOT);
    if ("aggregate".equals(engine)) return "aggregation";
    return engine;
  }

  /**
   * True when any split carries a non-null deletion file. The bitmap is
   * applied inside the run, before merge.
   */
  public static boolean hasDeletionVector(List<PaimonSplit> splits) {
    if (splits == null) return false;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        if (!(split instanceof DataSplit)) continue;
        DataSplit dataSplit = (DataSplit) split;
        if (!dataSplit.deletionFiles().isPresent()) continue;
        for (DeletionFile del : dataSplit.deletionFiles().get()) {
          if (del != null) return true;
        }
      }
    }
    return false;
  }

  /** True when the table or any data file is ORC. */
  public static boolean usesOrc(DataTable table, List<PaimonSplit> splits) {
    Map<String, String> options = table == null || table.options() == null
        ? Collections.emptyMap() : table.options();
    String tableFormat = new CoreOptions(options).fileFormatString();
    if (tableFormat != null && "orc".equalsIgnoreCase(tableFormat)) return true;
    if (splits == null) return false;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        if (!(split instanceof DataSplit)) continue;
        DataSplit dataSplit = (DataSplit) split;
        if (dataSplit.dataFiles() == null) continue;
        for (DataFileMeta meta : dataSplit.dataFiles()) {
          if (meta == null || meta.fileFormat() == null) continue;
          if ("orc".equalsIgnoreCase(meta.fileFormat())) return true;
        }
      }
    }
    return false;
  }

  /**
   * Parquet or ORC files and one schema id. Level 0 stays a separate file.
   * A deletion vector is allowed when {@link #DV_ORC_EXECUTION_ENABLED}.
   */
  static String ineligibleFilesReason(DataSplit dataSplit) {
    if (dataSplit.dataFiles() == null || dataSplit.dataFiles().isEmpty()) {
      return "empty-merge-unit";
    }
    if (!DV_ORC_EXECUTION_ENABLED && dataSplit.deletionFiles().isPresent()) {
      for (DeletionFile del : dataSplit.deletionFiles().get()) {
        if (del != null) return "deletion-vector";
      }
    }
    Integer schemaId = null;
    for (DataFileMeta meta : dataSplit.dataFiles()) {
      if (meta == null) return "null-data-file";
      String fileReason = formatReason(meta.fileFormat());
      if (fileReason != null) return fileReason;
      int fileSchema = (int) meta.schemaId();
      if (schemaId == null) {
        schemaId = fileSchema;
      } else if (schemaId.intValue() != fileSchema) {
        return "mixed-schema-id";
      }
    }
    return null;
  }

  /** Null when the format may be read as an ordered run. */
  private static String formatReason(String format) {
    if (format == null || format.isEmpty()) return null;
    String normalized = format.toLowerCase(Locale.ROOT);
    if ("parquet".equals(normalized)) return null;
    if (DV_ORC_EXECUTION_ENABLED && "orc".equals(normalized)) return null;
    return "format:" + normalized;
  }
}

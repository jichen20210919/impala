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
 * the splits are Parquet primary-key dedup merge units with no deletion
 * vector. Aggregation, partial-update, and first-row stay parked.
 * {@link #EXECUTION_ENABLED} selects {@code NATIVE_HDFS_MOR_NO_DV} for a
 * null result. AUTO still ignores that outcome until its own flag is set.
 */
public final class PaimonMorEligibility {
  /**
   * Forced dedup MOR is wired. Eligible Parquet dedup with no deletion
   * vector returns {@code NATIVE_HDFS_MOR_NO_DV}.
   */
  public static final boolean EXECUTION_ENABLED = true;

  private PaimonMorEligibility() {}

  /**
   * Null when every non-raw split is a Parquet dedup merge unit with one
   * schema id and no deletion vector. Non-null is a short reason.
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
    if (format != null && !format.isEmpty()
        && !"parquet".equalsIgnoreCase(format)) {
      return "format:" + format.toLowerCase(Locale.ROOT);
    }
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
   * Parquet files, one schema id, no deletion vector. Level 0 stays a
   * separate file; this method does not concatenate runs.
   */
  static String ineligibleFilesReason(DataSplit dataSplit) {
    if (dataSplit.dataFiles() == null || dataSplit.dataFiles().isEmpty()) {
      return "empty-merge-unit";
    }
    if (dataSplit.deletionFiles().isPresent()) {
      for (DeletionFile del : dataSplit.deletionFiles().get()) {
        if (del != null) return "deletion-vector";
      }
    }
    Integer schemaId = null;
    for (DataFileMeta meta : dataSplit.dataFiles()) {
      if (meta == null) return "null-data-file";
      String fmt = meta.fileFormat();
      if (fmt != null && !fmt.isEmpty() && !"parquet".equalsIgnoreCase(fmt)) {
        return "format:" + fmt.toLowerCase(Locale.ROOT);
      }
      int fileSchema = (int) meta.schemaId();
      if (schemaId == null) {
        schemaId = fileSchema;
      } else if (schemaId.intValue() != fileSchema) {
        return "mixed-schema-id";
      }
    }
    return null;
  }
}

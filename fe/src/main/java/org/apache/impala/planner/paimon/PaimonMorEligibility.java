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
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowType;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Gates for Impala-native MOR (deduplicate, aggregation, thin partial-update
 * without sequence-group, and first-row). A null return means the split set may
 * use {@code PaimonMorScanNode} under {@code PAIMON_SCAN_TYPE=NATIVE_MOR} or
 * {@code AUTO} when HDFS-raw is ineligible.
 *
 * Physical DVs must be applied inside each ordered run before merge.
 */
public final class PaimonMorEligibility {
  private static final String FIELD_AGG_PREFIX = "fields.";
  private static final String FIELD_AGG_SUFFIX = ".aggregate-function";
  private static final String FIELDS_DEFAULT_AGG = "fields.default-aggregate-function";

  private PaimonMorEligibility() {}

  /**
   * Null when the table/splits look like native MOR candidates. Non-null is a
   * short ineligibility reason (merge engine, unsupported agg, format, raw).
   */
  public static String ineligibleReason(DataTable table, List<PaimonSplit> splits) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    if (table.primaryKeys() == null || table.primaryKeys().isEmpty()) {
      return "not-primary-key";
    }
    CoreOptions core = new CoreOptions(options);
    String engine = core.mergeEngine().toString().toLowerCase(Locale.ROOT);
    if ("deduplicate".equals(engine)) {
      // ok
    } else if ("aggregation".equals(engine)) {
      String aggReason = ineligibleAggregationReason(table, options);
      if (aggReason != null) return aggReason;
    } else if ("partial-update".equals(engine)) {
      String puReason = ineligiblePartialUpdateReason(options);
      if (puReason != null) return puReason;
    } else if ("first-row".equals(engine)) {
      // ok; retracts require ignore-delete at runtime (same as Paimon)
    } else {
      return "merge-engine:" + engine;
    }

    String format = core.fileFormatString();
    if (format != null && !format.isEmpty()
        && !"parquet".equalsIgnoreCase(format)
        && !"orc".equalsIgnoreCase(format)) {
      return "format:" + format.toLowerCase(Locale.ROOT);
    }

    // Empty snapshot → empty MOR plan (matches JNI). Do not reject no-splits.
    if (splits == null || splits.isEmpty()) return null;
    boolean sawNonRaw = false;
    boolean sawAny = false;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        if (!(split instanceof DataSplit)) return "non-data-split";
        DataSplit dataSplit = (DataSplit) split;
        if (dataSplit.isStreaming()) return "streaming-split";
        sawAny = true;
        if (dataSplit.rawConvertible()) {
          // Still gate file formats when we later allow raw agg/partial-update.
          String fileReason = ineligibleFilesReason(dataSplit);
          if (fileReason != null) return fileReason;
          continue;
        }
        sawNonRaw = true;
        String fileReason = ineligibleFilesReason(dataSplit);
        if (fileReason != null) return fileReason;
      }
    }
    if (!sawAny) return null;
    if (!sawNonRaw) {
      // Dedup raw splits belong on NATIVE_HDFS under AUTO. Aggregation /
      // partial-update / first-row may still use NATIVE_MOR (often a single
      // already-merged file after writer-side upsert).
      if ("aggregation".equals(engine) || "partial-update".equals(engine)
          || "first-row".equals(engine)) {
        return null;
      }
      return "all-raw-convertible";
    }
    return null;
  }

  /**
   * Thin aggregation matrix: primary_key / last_value / last_non_null_value /
   * sum(BIGINT). Null when every non-PK value column is supported.
   */
  static String ineligibleAggregationReason(
      DataTable table, Map<String, String> options) {
    Set<String> pks = new HashSet<>();
    for (String pk : table.primaryKeys()) {
      pks.add(pk.toLowerCase(Locale.ROOT));
    }
    Set<String> sequenceFields = new HashSet<>();
    String seqOpt = options.get("sequence.field");
    if (seqOpt != null && !seqOpt.isEmpty()) {
      for (String s : seqOpt.split(",")) {
        sequenceFields.add(s.trim().toLowerCase(Locale.ROOT));
      }
    }
    String defaultAgg = options.get(FIELDS_DEFAULT_AGG);
    if (defaultAgg == null || defaultAgg.isEmpty()) {
      defaultAgg = "last_non_null_value";
    }
    RowType rowType = table.rowType();
    for (DataField field : rowType.getFields()) {
      String name = field.name();
      String lower = name.toLowerCase(Locale.ROOT);
      String agg;
      if (pks.contains(lower)) {
        agg = "primary_key";
      } else if (sequenceFields.contains(lower)) {
        agg = "last_value";
      } else {
        String key = FIELD_AGG_PREFIX + name + FIELD_AGG_SUFFIX;
        agg = options.get(key);
        if (agg == null || agg.isEmpty()) {
          // Also try lowercase field name (Impala identifiers).
          agg = options.get(FIELD_AGG_PREFIX + lower + FIELD_AGG_SUFFIX);
        }
        if (agg == null || agg.isEmpty()) agg = defaultAgg;
      }
      String normalized = normalizeAgg(agg);
      if (normalized == null) {
        return "agg-function:" + lower + "=" + agg.toLowerCase(Locale.ROOT);
      }
      if ("sum".equals(normalized)
          && field.type().getTypeRoot() != DataTypeRoot.BIGINT) {
        return "agg-sum-type:" + lower;
      }
    }
    return null;
  }

  /** Null when the name is outside the supported thin matrix. */
  static String normalizeAgg(String agg) {
    if (agg == null) return null;
    String n = agg.toLowerCase(Locale.ROOT).trim();
    switch (n) {
      case "sum":
      case "last_value":
      case "last_non_null_value":
      case "last_non_null":
      case "primary_key":
        return "last_non_null".equals(n) ? "last_non_null_value" : n;
      default:
        return null;
    }
  }

  /**
   * Resolves per-column aggregators for thrift (lowercase names). Primary keys
   * are included as {@code primary_key}. Defaults match Paimon.
   */
  public static java.util.LinkedHashMap<String, String> resolveAggColumns(
      DataTable table) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    java.util.LinkedHashMap<String, String> out = new java.util.LinkedHashMap<>();
    Set<String> pks = new HashSet<>();
    for (String pk : table.primaryKeys()) {
      pks.add(pk.toLowerCase(Locale.ROOT));
    }
    Set<String> sequenceFields = new HashSet<>();
    String seqOpt = options.get("sequence.field");
    if (seqOpt != null && !seqOpt.isEmpty()) {
      for (String s : seqOpt.split(",")) {
        sequenceFields.add(s.trim().toLowerCase(Locale.ROOT));
      }
    }
    String defaultAgg = options.get(FIELDS_DEFAULT_AGG);
    if (defaultAgg == null || defaultAgg.isEmpty()) {
      defaultAgg = "last_non_null_value";
    }
    for (DataField field : table.rowType().getFields()) {
      String lower = field.name().toLowerCase(Locale.ROOT);
      String agg;
      if (pks.contains(lower)) {
        agg = "primary_key";
      } else if (sequenceFields.contains(lower)) {
        agg = "last_value";
      } else {
        String key = FIELD_AGG_PREFIX + field.name() + FIELD_AGG_SUFFIX;
        agg = options.get(key);
        if (agg == null || agg.isEmpty()) {
          agg = options.get(FIELD_AGG_PREFIX + lower + FIELD_AGG_SUFFIX);
        }
        if (agg == null || agg.isEmpty()) agg = defaultAgg;
      }
      String normalized = normalizeAgg(agg);
      out.put(lower, normalized != null ? normalized : "last_non_null_value");
    }
    return out;
  }

  public static boolean aggregationRemoveRecordOnDelete(DataTable table) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    String v = options.get("aggregation.remove-record-on-delete");
    return v != null && Boolean.parseBoolean(v);
  }

  /**
   * Thin partial-update: no {@code sequence-group} field options. Sequence-group
   * retract/partial-delete stays on JNI.
   */
  static String ineligiblePartialUpdateReason(Map<String, String> options) {
    for (String key : options.keySet()) {
      if (key == null) continue;
      String lower = key.toLowerCase(Locale.ROOT);
      if (lower.contains("sequence-group")) {
        return "partial-update-sequence-group";
      }
    }
    String removeOnSeq =
        options.get("partial-update.remove-record-on-sequence-group");
    if (removeOnSeq != null && !removeOnSeq.isEmpty()) {
      return "partial-update-sequence-group";
    }
    return null;
  }

  public static boolean partialUpdateRemoveRecordOnDelete(DataTable table) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    String v = options.get("partial-update.remove-record-on-delete");
    return v != null && Boolean.parseBoolean(v);
  }

  public static boolean ignoreDelete(DataTable table) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    CoreOptions core = new CoreOptions(options);
    if (core.ignoreDelete()) return true;
    // Engine-scoped aliases used by some table options.
    for (String key : new String[] {
             "ignore-delete", "partial-update.ignore-delete",
             "deduplicate.ignore-delete", "first-row.ignore-delete"}) {
      String v = options.get(key);
      if (v != null && Boolean.parseBoolean(v)) return true;
    }
    return false;
  }

  /**
   * Thin matrix: Parquet/ORC files inside each non-raw merge unit. Mixed
   * {@code schema_id} within a unit is allowed; BE columnar scanners project by
   * Paimon field id onto the current scan tuple (missing fields null). Null when
   * the DataSplit files look eligible.
   */
  static String ineligibleFilesReason(DataSplit dataSplit) {
    if (dataSplit.dataFiles() == null || dataSplit.dataFiles().isEmpty()) {
      return "empty-merge-unit";
    }
    for (org.apache.paimon.io.DataFileMeta meta : dataSplit.dataFiles()) {
      if (meta == null) return "null-data-file";
      String fmt = meta.fileFormat();
      if (fmt != null && !fmt.isEmpty() && !"parquet".equalsIgnoreCase(fmt)
          && !"orc".equalsIgnoreCase(fmt)) {
        return "format:" + fmt.toLowerCase(Locale.ROOT);
      }
    }
    return null;
  }
}

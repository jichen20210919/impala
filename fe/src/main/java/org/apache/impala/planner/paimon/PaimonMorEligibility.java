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
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Gates for direct {@code NATIVE_HDFS} MOR. A null return means the splits
 * are Parquet or ORC dedup, thin-aggregation, first-row, or thin
 * partial-update merge units. Sequence-group partial-update stays parked.
 * {@link #EXECUTION_ENABLED} selects a MOR
 * outcome for a null result. Deletion vectors and ORC are executed only
 * when {@link #DV_ORC_EXECUTION_ENABLED} is set. AUTO selects aggregation
 * when {@code PaimonScanPlanner.AUTO_AGGREGATION_MOR} is set, first-row
 * when {@code PaimonScanPlanner.AUTO_FIRST_ROW_MOR} is set, and thin
 * partial-update when {@code PaimonScanPlanner.AUTO_PARTIAL_UPDATE_MOR}
 * is set.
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

  private static final String FIELD_AGG_PREFIX = "fields.";
  private static final String FIELD_AGG_SUFFIX = ".aggregate-function";
  private static final String FIELDS_DEFAULT_AGG =
      "fields.default-aggregate-function";

  private PaimonMorEligibility() {}

  /**
   * Null when every non-raw split is a Parquet or ORC dedup, supported
   * aggregation, first-row, or thin partial-update merge unit with one
   * schema id. A deletion
   * vector is allowed when {@link #DV_ORC_EXECUTION_ENABLED} is set.
   * Non-null is a short
   * reason. Parked engines use the {@code merge-engine:} prefix. Unsupported
   * aggregators use the {@code agg-} prefix.
   */
  public static String ineligibleReason(DataTable table, List<PaimonSplit> splits) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    if (table.primaryKeys() == null || table.primaryKeys().isEmpty()) {
      return "not-primary-key";
    }
    String engine = mergeEngine(options);
    if ("deduplicate".equals(engine)) {
      // Supported.
    } else if ("aggregation".equals(engine)) {
      String aggReason = ineligibleAggregationReason(table, options);
      if (aggReason != null) return aggReason;
    } else if ("first-row".equals(engine)) {
      // Retracts require ignore-delete at execution time.
    } else if ("partial-update".equals(engine)) {
      String puReason = ineligiblePartialUpdateReason(options);
      if (puReason != null) return puReason;
    } else {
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
   * Thin aggregation matrix: primary_key, last_value, last_non_null_value,
   * and sum of BIGINT. Null when every column is supported.
   */
  static String ineligibleAggregationReason(
      DataTable table, Map<String, String> options) {
    Set<String> pks = new HashSet<>();
    if (table.primaryKeys() != null) {
      for (String pk : table.primaryKeys()) {
        pks.add(pk.toLowerCase(Locale.ROOT));
      }
    }
    Set<String> sequenceFields = sequenceFields(options);
    String defaultAgg = defaultAgg(options);
    for (DataField field : table.rowType().getFields()) {
      String lower = field.name().toLowerCase(Locale.ROOT);
      String agg = aggForField(field.name(), lower, pks, sequenceFields,
          options, defaultAgg);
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
      case "primary_key":
        return n;
      case "last_non_null":
        return "last_non_null_value";
      default:
        return null;
    }
  }

  /**
   * Per-column aggregators for thrift, lowercase names. Primary keys are
   * {@code primary_key}. Sequence fields are {@code last_value}.
   */
  public static LinkedHashMap<String, String> resolveAggColumns(DataTable table) {
    Map<String, String> options = table.options() == null
        ? Collections.emptyMap() : table.options();
    LinkedHashMap<String, String> out = new LinkedHashMap<>();
    Set<String> pks = new HashSet<>();
    if (table.primaryKeys() != null) {
      for (String pk : table.primaryKeys()) {
        pks.add(pk.toLowerCase(Locale.ROOT));
      }
    }
    Set<String> sequenceFields = sequenceFields(options);
    String defaultAgg = defaultAgg(options);
    for (DataField field : table.rowType().getFields()) {
      String lower = field.name().toLowerCase(Locale.ROOT);
      String agg = aggForField(field.name(), lower, pks, sequenceFields,
          options, defaultAgg);
      String normalized = normalizeAgg(agg);
      out.put(lower, normalized != null ? normalized : "last_non_null_value");
    }
    return out;
  }

  /**
   * True when ignore-delete or an engine-scoped alias is set. First-row
   * retracts are skipped only when this is true.
   */
  public static boolean ignoreDelete(DataTable table) {
    Map<String, String> options = table.options() == null
        ? Collections.emptyMap() : table.options();
    for (String key : new String[] {
        "ignore-delete", "first-row.ignore-delete",
        "partial-update.ignore-delete", "deduplicate.ignore-delete"}) {
      String value = options.get(key);
      if (value != null && Boolean.parseBoolean(value)) return true;
    }
    return false;
  }

  /**
   * Null when partial-update has no sequence-group options. Sequence-group
   * stays on the table-state route until its own commit.
   */
  static String ineligiblePartialUpdateReason(Map<String, String> options) {
    if (options == null) return null;
    for (String key : options.keySet()) {
      if (key == null) continue;
      if (key.toLowerCase(Locale.ROOT).contains("sequence-group")) {
        return "merge-engine:partial-update-sequence-group";
      }
    }
    return null;
  }

  public static boolean partialUpdateRemoveRecordOnDelete(DataTable table) {
    Map<String, String> options = table.options() == null
        ? Collections.emptyMap() : table.options();
    String value = options.get("partial-update.remove-record-on-delete");
    return value != null && Boolean.parseBoolean(value);
  }

  public static boolean aggregationRemoveRecordOnDelete(DataTable table) {
    Map<String, String> options = table.options() == null
        ? Collections.emptyMap() : table.options();
    String value = options.get("aggregation.remove-record-on-delete");
    return value != null && Boolean.parseBoolean(value);
  }

  private static Set<String> sequenceFields(Map<String, String> options) {
    Set<String> sequenceFields = new HashSet<>();
    String seqOpt = options.get("sequence.field");
    if (seqOpt == null || seqOpt.isEmpty()) return sequenceFields;
    for (String name : seqOpt.split(",")) {
      sequenceFields.add(name.trim().toLowerCase(Locale.ROOT));
    }
    return sequenceFields;
  }

  private static String defaultAgg(Map<String, String> options) {
    String defaultAgg = options.get(FIELDS_DEFAULT_AGG);
    if (defaultAgg == null || defaultAgg.isEmpty()) return "last_non_null_value";
    return defaultAgg;
  }

  private static String aggForField(String name, String lower, Set<String> pks,
      Set<String> sequenceFields, Map<String, String> options, String defaultAgg) {
    if (pks.contains(lower)) return "primary_key";
    if (sequenceFields.contains(lower)) return "last_value";
    String agg = options.get(FIELD_AGG_PREFIX + name + FIELD_AGG_SUFFIX);
    if (agg == null || agg.isEmpty()) {
      agg = options.get(FIELD_AGG_PREFIX + lower + FIELD_AGG_SUFFIX);
    }
    if (agg == null || agg.isEmpty()) return defaultAgg;
    return agg;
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

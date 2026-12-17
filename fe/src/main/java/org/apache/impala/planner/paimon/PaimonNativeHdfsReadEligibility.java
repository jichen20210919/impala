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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;

import org.apache.impala.catalog.paimon.PaimonAvroSchemas;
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
 * Central NATIVE_HDFS eligibility classifier (C04). Produces an outcome and a
 * precise reason code. Does not select an execution backend by itself.
 * {@code PaimonScanPlanner} uses raw outcomes for AUTO and forced
 * {@code NATIVE_HDFS}. Other outcomes stay on the table-state router under
 * AUTO, and fail closed when {@code NATIVE_HDFS} is forced. Full-file Avro
 * with a deletion vector is eligible. Partial or multi-range Avro+DV is not.
 * Parquet dedup with no deletion vector is {@code NATIVE_HDFS_MOR_NO_DV}.
 * Parquet or ORC dedup with a deletion vector is
 * {@code NATIVE_HDFS_MOR_WITH_DV}. ORC dedup with no deletion vector stays
 * {@code NATIVE_HDFS_MOR_NO_DV}. Thin aggregation is the same MOR outcome.
 * Parked merge engines and unsupported aggregators report
 * {@code UNSUPPORTED_MERGE_ENGINE}. Other non-raw splits report
 * {@code REQUIRES_LSM_MERGE}.
 */
public final class PaimonNativeHdfsReadEligibility {
  /**
   * Parquet, ORC, and Avro. Avro with a deletion vector is eligible only when
   * every such file is one full-file raw range.
   */
  private static final Set<String> HDFS_FORMATS =
      ImmutableSet.of("parquet", "orc", "avro");

  public enum Outcome {
    NATIVE_HDFS_RAW_NO_DV,
    NATIVE_HDFS_RAW_WITH_DV,
    NATIVE_HDFS_MOR_NO_DV,
    NATIVE_HDFS_MOR_WITH_DV,
    NOT_NATIVE_HDFS_ELIGIBLE
  }

  /** Plan/profile reason codes from the NATIVE_HDFS design. */
  public static final String UNKNOWN_SPLIT_TYPE = "UNKNOWN_SPLIT_TYPE";
  public static final String STREAMING_SPLIT = "STREAMING_SPLIT";
  public static final String REQUIRES_LSM_MERGE = "REQUIRES_LSM_MERGE";
  public static final String UNSUPPORTED_FILE_FORMAT = "UNSUPPORTED_FILE_FORMAT";
  public static final String UNSUPPORTED_FILE_SCHEMA = "UNSUPPORTED_FILE_SCHEMA";
  public static final String UNSUPPORTED_PHYSICAL_TYPE = "UNSUPPORTED_PHYSICAL_TYPE";
  public static final String UNSUPPORTED_EXTERNAL_PATH = "UNSUPPORTED_EXTERNAL_PATH";
  public static final String UNSUPPORTED_ROW_TRACKING = "UNSUPPORTED_ROW_TRACKING";
  public static final String DELETION_VECTOR_SUPPORT_DISABLED =
      "DELETION_VECTOR_SUPPORT_DISABLED";
  public static final String UNSUPPORTED_DELETION_VECTOR = "UNSUPPORTED_DELETION_VECTOR";
  public static final String UNSUPPORTED_MERGE_ENGINE = "UNSUPPORTED_MERGE_ENGINE";
  public static final String DATA_EVOLUTION = "UNSUPPORTED_FILE_SCHEMA";

  public static final class Result {
    private final Outcome outcome_;
    private final String reason_;

    public Result(Outcome outcome, String reason) {
      outcome_ = Preconditions.checkNotNull(outcome);
      reason_ = reason;
    }

    public Outcome getOutcome() { return outcome_; }

    public String getReason() { return reason_; }

    public boolean isEligible() {
      return outcome_ != Outcome.NOT_NATIVE_HDFS_ELIGIBLE;
    }
  }

  private PaimonNativeHdfsReadEligibility() {}

  public static Result evaluate(DataTable table, List<PaimonSplit> splits) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    if (dataEvolutionEnabled(options)) {
      return ineligible(DATA_EVOLUTION + ":data-evolution");
    }
    // The native scan cannot produce the row lineage columns row_id and
    // sequence_number.
    if (Boolean.parseBoolean(options.get(CoreOptions.ROW_TRACKING_ENABLED.key()))) {
      return ineligible(UNSUPPORTED_ROW_TRACKING + ":row-tracking");
    }
    String fileFormat = new CoreOptions(options).fileFormatString();
    String formatReason = formatReason(fileFormat);
    if (formatReason != null) return ineligible(formatReason);

    boolean anyDv = false;
    boolean anyAvro = isAvro(fileFormat);
    boolean anyNonRaw = false;
    if (splits != null) {
      for (PaimonSplit paimonSplit : splits) {
        if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
        for (Split split : paimonSplit.getSplit()) {
          SplitEval one = evaluateSplit(split);
          if (one.nonRaw) {
            anyNonRaw = true;
            continue;
          }
          if (!one.result.isEligible()) return one.result;
          if (one.result.getOutcome() == Outcome.NATIVE_HDFS_RAW_WITH_DV) anyDv = true;
          if (one.avro) anyAvro = true;
        }
      }
    }
    if (anyNonRaw) return morResult(table, splits);
    String avroDv = PaimonAvroDvRangePolicy.rejection(splits);
    if (avroDv != null) return ineligible(avroDv);
    if (anyAvro) {
      String schema = PaimonAvroSchemas.readerRejection(table);
      if (schema != null) return ineligible(schema);
      String evolved = avroEvolutionRejection(table, splits);
      if (evolved != null) return ineligible(evolved);
    }
    return new Result(
        anyDv ? Outcome.NATIVE_HDFS_RAW_WITH_DV : Outcome.NATIVE_HDFS_RAW_NO_DV, null);
  }

  /** Null when eligible; otherwise the reason string for errors / EXPLAIN. */
  public static String ineligibleReason(DataTable table, List<PaimonSplit> splits) {
    Result result = evaluate(table, splits);
    return result.isEligible() ? null : result.getReason();
  }

  private static SplitEval evaluateSplit(Split split) {
    if (split instanceof IndexedSplit) {
      IndexedSplit indexed = (IndexedSplit) split;
      if (indexed.scores() != null && indexed.scores().length > 0) {
        return SplitEval.ineligible(UNKNOWN_SPLIT_TYPE + ":index-split:scores");
      }
      return SplitEval.ineligible(UNKNOWN_SPLIT_TYPE + ":index-split");
    }
    if (!(split instanceof DataSplit)) {
      return SplitEval.ineligible(UNKNOWN_SPLIT_TYPE);
    }
    DataSplit dataSplit = (DataSplit) split;
    if (dataSplit.isStreaming()) {
      return SplitEval.ineligible(STREAMING_SPLIT);
    }
    if (!dataSplit.rawConvertible()) {
      return SplitEval.nonRaw();
    }
    Optional<List<RawFile>> rawFiles = dataSplit.convertToRawFiles();
    if (!rawFiles.isPresent()) {
      return SplitEval.nonRaw();
    }
    boolean avro = false;
    for (RawFile rawFile : rawFiles.get()) {
      if (rawFile == null) continue;
      String reason = formatReason(rawFile.format());
      if (reason != null) return SplitEval.ineligible(reason);
      if (isAvro(rawFile.format())) avro = true;
    }
    boolean hasDv = false;
    if (dataSplit.deletionFiles().isPresent()) {
      for (org.apache.paimon.table.source.DeletionFile del :
          dataSplit.deletionFiles().get()) {
        if (del != null) {
          hasDv = true;
          break;
        }
      }
    }
    return new SplitEval(new Result(
        hasDv ? Outcome.NATIVE_HDFS_RAW_WITH_DV : Outcome.NATIVE_HDFS_RAW_NO_DV, null),
        avro, false);
  }

  private static String avroEvolutionRejection(
      DataTable table, List<PaimonSplit> splits) {
    if (splits == null) return null;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        if (!(split instanceof DataSplit)) continue;
        DataSplit dataSplit = (DataSplit) split;
        Optional<List<RawFile>> raws = dataSplit.convertToRawFiles();
        if (!raws.isPresent()) continue;
        for (RawFile raw : raws.get()) {
          if (raw == null || !isAvro(raw.format())) continue;
          String reason = PaimonAvroSchemas.fileEvolutionRejection(
              table, raw.schemaId());
          if (reason != null) return reason;
        }
      }
    }
    return null;
  }

  private static boolean isAvro(String format) {
    return format != null && "avro".equals(format.toLowerCase(Locale.ROOT));
  }

  private static Result ineligible(String reason) {
    return new Result(Outcome.NOT_NATIVE_HDFS_ELIGIBLE, reason);
  }

  /**
   * Non-raw classification. Parked engines and unsupported aggregators fail
   * with {@code UNSUPPORTED_MERGE_ENGINE}. Dedup that is not executable yet,
   * and every other non-raw shape, fail with {@code REQUIRES_LSM_MERGE}.
   */
  private static Result morResult(DataTable table, List<PaimonSplit> splits) {
    String detail = PaimonMorEligibility.ineligibleReason(table, splits);
    if (detail != null && detail.startsWith("merge-engine:")) {
      return ineligible(UNSUPPORTED_MERGE_ENGINE + ":"
          + detail.substring("merge-engine:".length()));
    }
    if (detail != null && (detail.startsWith("agg-")
        || detail.startsWith("sequence-group")
        || detail.startsWith("partial-update-"))) {
      return ineligible(UNSUPPORTED_MERGE_ENGINE + ":" + detail);
    }
    if (detail == null && PaimonMorEligibility.EXECUTION_ENABLED) {
      if (PaimonMorEligibility.hasDeletionVector(splits)) {
        return new Result(Outcome.NATIVE_HDFS_MOR_WITH_DV, null);
      }
      return new Result(Outcome.NATIVE_HDFS_MOR_NO_DV, null);
    }
    return ineligible(REQUIRES_LSM_MERGE);
  }

  private static final class SplitEval {
    final Result result;
    final boolean avro;
    final boolean nonRaw;

    SplitEval(Result result, boolean avro, boolean nonRaw) {
      this.result = result;
      this.avro = avro;
      this.nonRaw = nonRaw;
    }

    static SplitEval ineligible(String reason) {
      return new SplitEval(
          new Result(Outcome.NOT_NATIVE_HDFS_ELIGIBLE, reason), false, false);
    }

    static SplitEval nonRaw() {
      return new SplitEval(
          new Result(Outcome.NOT_NATIVE_HDFS_ELIGIBLE, REQUIRES_LSM_MERGE),
          false, true);
    }
  }

  private static boolean dataEvolutionEnabled(Map<String, String> options) {
    String value = options.get(CoreOptions.DATA_EVOLUTION_ENABLED.key());
    return value != null && Boolean.parseBoolean(value);
  }

  private static String formatReason(String format) {
    if (format == null || format.isEmpty()) return null;
    String normalized = format.toLowerCase(Locale.ROOT);
    if (HDFS_FORMATS.contains(normalized)) return null;
    return UNSUPPORTED_FILE_FORMAT + ":" + normalized;
  }
}

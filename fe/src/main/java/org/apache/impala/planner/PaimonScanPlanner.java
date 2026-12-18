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

package org.apache.impala.planner;

import com.google.common.base.Preconditions;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.ModifyStmt;
import org.apache.impala.analysis.MultiAggregateInfo;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.catalog.paimon.PaimonCompactionUtil;
import org.apache.impala.catalog.paimon.FePaimonBranchSupport;
import org.apache.impala.catalog.paimon.FePaimonIncrementalSupport;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonSearchTable;
import org.apache.impala.catalog.paimon.PaimonSnapshotStaleness;
import org.apache.impala.catalog.paimon.PaimonTimeTravelTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.paimon.PaimonAvroDvRangePolicy;
import org.apache.impala.planner.paimon.PaimonFilePositionSlots;
import org.apache.impala.planner.paimon.PaimonJniReadFilter;
import org.apache.impala.planner.paimon.PaimonMorEligibility;
import org.apache.impala.planner.paimon.PaimonNativeHdfsReadEligibility;
import org.apache.impala.planner.paimon.PaimonNativeHdfsReadEligibility.Outcome;
import org.apache.impala.planner.paimon.PaimonNativeHdfsReadEligibility.Result;
import org.apache.impala.planner.paimon.PaimonScanPlanContext;
import org.apache.impala.planner.paimon.PaimonScanRouter;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.impala.thrift.TPaimonScanTypeMode;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * ScanNode factory for Paimon. JNI and paimon-cpp keep {@link PaimonScanNode}.
 * Forced {@code NATIVE_HDFS} uses {@link PaimonNativeHdfsScanNode} for raw
 * Parquet, ORC, or Avro, including a mix of those formats. A raw scan with
 * deletion vectors is wrapped in {@link PaimonDeleteNode}. Avro+DV is one
 * full-file range per file. Partial or multi-range Avro+DV is ineligible.
 * When the query references {@code INPUT__FILE__NAME} or
 * {@code FILE__POSITION} and there is no deletion vector, those hidden slots
 * are materialized on the scan. {@code AUTO} selects the HDFS path for raw
 * Parquet or ORC, with or without deletion vectors, and for wholly eligible
 * Avro and mixed Parquet/ORC/Avro scans. That includes full-file Avro+DV
 * and mixed scans that contain Avro plus a deletion vector. Partial or
 * multi-range Avro+DV stays ineligible. Direct MOR is not selected. Set
 * {@link #AUTO_FULL_FILE_AVRO_DV} false to restore the C17 AUTO route, or
 * {@link #AUTO_RAW_AVRO_NO_DV} false to restore the earlier route for Avro
 * with no deletion vector.
 */
public class PaimonScanPlanner {
  private static final Logger LOG = LoggerFactory.getLogger(PaimonScanPlanner.class);

  /**
   * Wholly eligible Avro and mixed Parquet/ORC/Avro scans with no deletion
   * vector. Forced {@code NATIVE_HDFS} does not consult this flag. Set this
   * false to keep AUTO on the C09/C16 route for Avro.
   */
  static final boolean AUTO_RAW_AVRO_NO_DV = true;

  /**
   * Full-file Avro deletion vectors, and mixed scans that contain Avro plus
   * any deletion vector. Forced {@code NATIVE_HDFS} does not consult this
   * flag. Set false to keep AUTO on the C17 route for that mix. Partial
   * and multi-range Avro+DV stay ineligible either way.
   */
  static final boolean AUTO_FULL_FILE_AVRO_DV = true;

  /**
   * AUTO selects Parquet dedup MOR with no deletion vector. Forced
   * NATIVE_HDFS does not consult this flag. Set false to keep AUTO on
   * the table-state route for that shape.
   */
  static final boolean AUTO_PARQUET_DEDUP_MOR_NO_DV = true;

  /**
   * AUTO selects Parquet or ORC dedup MOR, including deletion vectors.
   * Forced NATIVE_HDFS does not consult this flag. Revert this commit to
   * keep those shapes on the table-state route while Parquet dedup with
   * no deletion vector still follows {@link #AUTO_PARQUET_DEDUP_MOR_NO_DV}.
   */
  static final boolean AUTO_PARQUET_ORC_MOR_DV = true;

  /**
   * AUTO selects aggregation MOR when the thin aggregator matrix matches.
   * Forced NATIVE_HDFS does not consult this flag. Revert this commit to
   * keep aggregation on the table-state route while forced execution from
   * C31a remains.
   */
  static final boolean AUTO_AGGREGATION_MOR = true;

  /**
   * AUTO selects first-row MOR. Forced NATIVE_HDFS does not consult this
   * flag. Revert this commit to keep first-row on the table-state route
   * while forced execution from C31c remains.
   */
  static final boolean AUTO_FIRST_ROW_MOR = true;

  /**
   * AUTO selects thin partial-update MOR with no sequence-group. Forced
   * NATIVE_HDFS does not consult this flag. Revert this commit to keep
   * partial-update on the table-state route while C31e remains. Sequence
   * groups follow {@link #AUTO_SEQUENCE_GROUP_MOR}.
   */
  static final boolean AUTO_PARTIAL_UPDATE_MOR = true;

  /**
   * AUTO selects partial-update MOR that uses an INT/BIGINT sequence-group.
   * Forced NATIVE_HDFS does not consult this flag. Revert this commit to
   * keep those tables on the table-state route while C31g remains. Thin
   * partial-update still follows {@link #AUTO_PARTIAL_UPDATE_MOR}.
   */
  static final boolean AUTO_SEQUENCE_GROUP_MOR = true;

  /** Explain/profile label kept for metadata tests. Execution no longer returns it. */
  public static final String NATIVE_HDFS_NOT_IMPLEMENTED = "not implemented";

  private Analyzer analyzer_;
  private PlannerContext ctx_;
  private TableRef tblRef_;
  private List<Expr> conjuncts_;
  private MultiAggregateInfo aggInfo_;

  private FePaimonTable table_;
  // If not null, only the data files with these names are scanned (OPTIMIZE TABLE).
  private Set<String> dataFileNames_ = null;

  public PaimonScanPlanner(Analyzer analyzer, PlannerContext ctx, TableRef paimonTblRef,
      List<Expr> conjuncts, MultiAggregateInfo aggInfo) throws ImpalaException {
    Preconditions.checkState(paimonTblRef.getTable() instanceof FePaimonTable);
    analyzer_ = analyzer;
    ctx_ = ctx;
    tblRef_ = paimonTblRef;
    conjuncts_ = conjuncts;
    aggInfo_ = aggInfo;
    table_ = (FePaimonTable) paimonTblRef.getTable();
    // OPTIMIZE TABLE reads exactly the files it rewrites.
    if (ctx_.isOptimize()) {
      dataFileNames_ = ctx_.getAnalysisResult().getOptimizeStmt().getPaimonFilesToScan();
    } else if (ctx_.getAnalysisResult().isUpdateStmt()
        || ctx_.getAnalysisResult().isDeleteStmt()) {
      // A copy-on-write UPDATE or DELETE reads exactly the files it rewrites.
      ModifyStmt modify = ctx_.getAnalysisResult().isUpdateStmt()
          ? ctx_.getAnalysisResult().getUpdateStmt()
          : ctx_.getAnalysisResult().getDeleteStmt();
      PaimonCompactionUtil.Selection selection = modify.getPaimonSelection();
      if (selection != null) dataFileNames_ = selection.getFileNames();
    } else if (ctx_.getAnalysisResult().isMergeStmt()) {
      PaimonCompactionUtil.Selection selection =
          ctx_.getAnalysisResult().getMergeStmt().getPaimonSelection();
      if (selection != null) dataFileNames_ = selection.getFileNames();
    }
  }

  public PlanNode createPaimonScanPlan() throws ImpalaException {
    Long staleDiskId = PaimonSnapshotStaleness.staleDiskSnapshotId(table_);
    if (staleDiskId != null) {
      // Splits still come from the live API table; warn so operators REFRESH
      // catalogs that do not emit HMS events for data-only commits.
      LOG.warn("Paimon catalog snapshot of {} may be stale (disk snapshot {}); "
          + "run REFRESH to reload Impala schema and file metadata",
          table_.getFullName(), staleDiskId);
    }
    TPaimonScanTypeMode mode = analyzer_.getQueryOptions().getPaimon_scan_type();
    if (mode == null) mode = TPaimonScanTypeMode.AUTO;
    if (mode == TPaimonScanTypeMode.NATIVE_HDFS) {
      return createNativeHdfsScanPlan(true);
    }
    // AUTO: wholly eligible raw Parquet/ORC, including supported DVs,
    // plus Avro and mixed Parquet/ORC/Avro. Full-file Avro+DV follows
    // AUTO_FULL_FILE_AVRO_DV. Partial and multi-range Avro+DV stay off.
    if (mode == TPaimonScanTypeMode.AUTO) {
      PlanNode hdfs = createNativeHdfsScanPlan(false);
      if (hdfs != null) return hdfs;
    }
    PaimonScanNode ret = new PaimonScanNode(
        ctx_.getNextNodeId(), tblRef_.getDesc(), conjuncts_, aggInfo_, table_);
    ret.setDataFileNames(dataFileNames_);
    ret.init(analyzer_);
    Preconditions.checkNotNull(ret.getPlanContext(),
        "PaimonScanNode must publish a shared PaimonScanPlanContext");
    LOG.trace("Paimon scan of {} planned {} splits via shared context",
        table_.getFullName(), ret.getPlanContext().getSplitCount());
    return ret;
  }

  /**
   * Plans an HDFS scan of the whole snapshot (no predicate pruning) so eligibility
   * sees every file. {@code failClosed} throws for forced {@code NATIVE_HDFS}.
   * AUTO passes false and keeps the table-state scanner when this returns null.
   * Planning failures still propagate.
   */
  private PlanNode createNativeHdfsScanPlan(boolean failClosed) throws ImpalaException {
    String structural = structuralBlockReason();
    if (structural != null) return blocked(failClosed, structural);
    Table apiTable = table_.getPaimonApiTable();
    PaimonScanPlanContext planCtx = PaimonScanPlanContext.plan(apiTable,
        PaimonJniReadFilter.empty(), Collections.emptyList(), /* topN */ null,
        /* limit */ -1, /* canPushLimit */ false, dataFileNames_);
    Result eligibility = PaimonNativeHdfsReadEligibility.evaluate(
        (DataTable) apiTable, planCtx.getPaimonSplits());
    String block = executionBlockReason(
        (DataTable) apiTable, eligibility, planCtx, !failClosed);
    if (block != null) return blocked(failClosed, block);
    if (eligibility.getOutcome() == Outcome.NATIVE_HDFS_MOR_NO_DV
        || eligibility.getOutcome() == Outcome.NATIVE_HDFS_MOR_WITH_DV) {
      PaimonMorScanNode mor = new PaimonMorScanNode(
          ctx_.getNextNodeId(), tblRef_, conjuncts_, table_, planCtx.getPaimonSplits());
      mor.init(analyzer_);
      String engine = PaimonMorEligibility.mergeEngine(
          ((DataTable) apiTable).options() == null ? Collections.emptyMap()
              : ((DataTable) apiTable).options());
      LOG.info("Paimon scan of {} uses Impala HDFS readers for {} merge",
          table_.getFullName(), engine);
      return mor;
    }
    PaimonNativeHdfsScanNode scan = new PaimonNativeHdfsScanNode(
        ctx_.getNextNodeId(), tblRef_, conjuncts_, aggInfo_, table_, planCtx);
    if (scan.hasDeletionVectors()) {
      boolean clearFilePathSlot =
          PaimonFilePositionSlots.addHiddenSlots(analyzer_, tblRef_);
      scan.init(analyzer_);
      LOG.info("Paimon scan of {} uses Impala HDFS readers with deletion vectors",
          table_.getFullName());
      return PaimonDeleteNode.create(
          ctx_.getNextNodeId(), scan, analyzer_, clearFilePathSlot);
    }
    // File-global positions for queries that name the virtual columns.
    PaimonFilePositionSlots.materializeIfReferenced(analyzer_, tblRef_);
    scan.init(analyzer_);
    LOG.info("Paimon scan of {} uses Impala HDFS readers",
        table_.getFullName());
    return scan;
  }

  private static PlanNode blocked(boolean failClosed, String reason)
      throws AnalysisException {
    if (failClosed) throw ineligible(reason);
    return null;
  }

  private static AnalysisException ineligible(String reason) {
    return new AnalysisException(
        "PAIMON_SCAN_TYPE=NATIVE_HDFS is not eligible: " + reason
            + " (native_hdfs_eligibility_reason=" + reason
            + "; existing_table_state_route=deferred; final_backend=none)");
  }

  /** Table shapes this commit does not execute, before split planning. */
  private String structuralBlockReason() {
    if (table_ instanceof PaimonSearchTable) return "search table";
    if (table_ instanceof FePaimonIncrementalSupport) return "incremental read";
    if (table_ instanceof FePaimonBranchSupport) return "branch table";
    if (table_ instanceof PaimonTimeTravelTable) {
      FePaimonTable base = ((PaimonTimeTravelTable) table_).getBase();
      if (base instanceof FePaimonBranchSupport) return "branch table";
    }
    if (!(table_.getPaimonApiTable() instanceof DataTable)) return "not a DataTable";
    return null;
  }

  /**
   * Execution is raw Parquet, ORC, or Avro. Deletion vectors are allowed,
   * including full-file Avro. Partial or multi-range Avro+DV is ineligible.
   * Other outcomes stay fail-closed for forced mode and delegate under AUTO.
   * {@code autoRoute} selects Avro with no deletion vector when
   * {@link #AUTO_RAW_AVRO_NO_DV} is set, and Avro plus a deletion vector when
   * {@link #AUTO_FULL_FILE_AVRO_DV} is set.
   */
  private static String executionBlockReason(DataTable table, Result result,
      PaimonScanPlanContext planCtx, boolean autoRoute) {
    List<PaimonSplit> splits = planCtx.getPaimonSplits();
    if (!result.isEligible()) return result.getReason();
    if (result.getOutcome() == Outcome.NATIVE_HDFS_MOR_NO_DV
        || result.getOutcome() == Outcome.NATIVE_HDFS_MOR_WITH_DV) {
      boolean hasDv = result.getOutcome() == Outcome.NATIVE_HDFS_MOR_WITH_DV;
      boolean orc = PaimonMorEligibility.usesOrc(table, splits);
      Map<String, String> options = table.options() == null
          ? Collections.emptyMap() : table.options();
      String engine = PaimonMorEligibility.mergeEngine(options);
      boolean hasSequenceGroup =
          !PaimonMorEligibility.parseSequenceGroups(options).isEmpty();
      String autoBlock = morAutoBlock(
          autoRoute, orc, hasDv, engine, hasSequenceGroup);
      if (autoBlock != null) return autoBlock;
      // Dynamic bucket and map shredding stay on the table-state scanner.
      // Forced NATIVE_HDFS does not consult that scanner's gates.
      if (autoRoute
          && PaimonScanRouter.nativeFallbackReason(table, splits) != null) {
        return PaimonNativeHdfsReadEligibility.REQUIRES_LSM_MERGE;
      }
      return null;
    }
    if (result.getOutcome() != Outcome.NATIVE_HDFS_RAW_NO_DV
        && result.getOutcome() != Outcome.NATIVE_HDFS_RAW_WITH_DV) {
      return "unsupported outcome " + result.getOutcome().name();
    }
    boolean avroPresent = isAvroFormat(tableFormat(table))
        || PaimonAvroDvRangePolicy.containsAvro(splits);
    boolean hasDv = result.getOutcome() == Outcome.NATIVE_HDFS_RAW_WITH_DV;
    String autoDv = autoAvroDeletionVectorBlock(autoRoute, avroPresent, hasDv);
    if (autoDv != null) return autoDv;
    String tableFormat = tableFormat(table);
    String formatBlock = rawFormatBlock(tableFormat, autoRoute);
    if (formatBlock != null) return formatBlock;
    return unsupportedRawFileReason(splits, autoRoute);
  }

  /**
   * Null when this format is wired. Null or empty format is Parquet.
   * AUTO passes {@code autoRoute} so Avro can stay unwired without changing
   * the forced path. CSV and other formats stay fail-closed in both modes.
   */
  public static String rawFormatBlock(String format, boolean autoRoute) {
    if (format == null || format.isEmpty()) return null;
    String normalized = format.toLowerCase(Locale.ROOT);
    if ("parquet".equals(normalized) || "orc".equals(normalized)) return null;
    if ("avro".equals(normalized)) {
      if (autoRoute && !AUTO_RAW_AVRO_NO_DV) {
        return "UNSUPPORTED_FILE_FORMAT:avro:not-wired";
      }
      return null;
    }
    return "UNSUPPORTED_FILE_FORMAT:" + normalized + ":not-wired";
  }

  /**
   * AUTO block for direct MOR. Null when the shape may use
   * {@code PaimonMorScanNode}. Parquet dedup with no deletion vector follows
   * {@link #AUTO_PARQUET_DEDUP_MOR_NO_DV}. ORC and any deletion vector follow
   * {@link #AUTO_PARQUET_ORC_MOR_DV}. Aggregation follows
   * {@link #AUTO_AGGREGATION_MOR}. First-row follows
   * {@link #AUTO_FIRST_ROW_MOR}. Thin partial-update follows
   * {@link #AUTO_PARTIAL_UPDATE_MOR}. Sequence-group partial-update follows
   * {@link #AUTO_SEQUENCE_GROUP_MOR}. Forced mode is not blocked here.
   * {@code mergeEngine} is the lowercase engine from
   * {@link PaimonMorEligibility#mergeEngine}.
   */
  public static String morAutoBlock(boolean autoRoute, boolean orc,
      boolean hasDeletionVector) {
    return morAutoBlock(autoRoute, orc, hasDeletionVector, "deduplicate");
  }

  public static String morAutoBlock(boolean autoRoute, boolean orc,
      boolean hasDeletionVector, String mergeEngine) {
    return morAutoBlock(autoRoute, orc, hasDeletionVector, mergeEngine, false);
  }

  public static String morAutoBlock(boolean autoRoute, boolean orc,
      boolean hasDeletionVector, String mergeEngine, boolean hasSequenceGroup) {
    if (!autoRoute) return null;
    if ("aggregation".equals(mergeEngine) && !AUTO_AGGREGATION_MOR) {
      return PaimonNativeHdfsReadEligibility.REQUIRES_LSM_MERGE;
    }
    if ("first-row".equals(mergeEngine) && !AUTO_FIRST_ROW_MOR) {
      return PaimonNativeHdfsReadEligibility.REQUIRES_LSM_MERGE;
    }
    if ("partial-update".equals(mergeEngine) && hasSequenceGroup
        && !AUTO_SEQUENCE_GROUP_MOR) {
      return PaimonNativeHdfsReadEligibility.REQUIRES_LSM_MERGE;
    }
    if ("partial-update".equals(mergeEngine) && !AUTO_PARTIAL_UPDATE_MOR) {
      return PaimonNativeHdfsReadEligibility.REQUIRES_LSM_MERGE;
    }
    if (orc || hasDeletionVector) {
      if (!AUTO_PARQUET_ORC_MOR_DV) {
        return PaimonNativeHdfsReadEligibility.REQUIRES_LSM_MERGE;
      }
      return null;
    }
    if (!AUTO_PARQUET_DEDUP_MOR_NO_DV) {
      return PaimonNativeHdfsReadEligibility.REQUIRES_LSM_MERGE;
    }
    return null;
  }

  /**
   * AUTO block for Avro combined with a deletion vector. Null when forced
   * mode is in use, when the scan has no such mix, or when
   * {@link #AUTO_FULL_FILE_AVRO_DV} is set. Partial and multi-range Avro+DV
   * are already rejected by eligibility and do not reach this helper.
   */
  public static String autoAvroDeletionVectorBlock(boolean autoRoute,
      boolean avroPresent, boolean hasDeletionVector) {
    if (autoRoute && !AUTO_FULL_FILE_AVRO_DV && avroPresent && hasDeletionVector) {
      return PaimonNativeHdfsReadEligibility.UNSUPPORTED_DELETION_VECTOR + ":avro";
    }
    return null;
  }

  private static String tableFormat(DataTable table) {
    return new CoreOptions(table.options()).fileFormatString();
  }

  private static boolean isAvroFormat(String format) {
    return format != null && "avro".equals(format.toLowerCase(Locale.ROOT));
  }

  private static String unsupportedRawFileReason(List<PaimonSplit> splits,
      boolean autoRoute) {
    if (splits == null) return null;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        if (!(split instanceof DataSplit)) continue;
        DataSplit dataSplit = (DataSplit) split;
        Optional<List<RawFile>> raws = dataSplit.convertToRawFiles();
        if (!raws.isPresent()) continue;
        for (RawFile raw : raws.get()) {
          if (raw == null) continue;
          String block = rawFormatBlock(raw.format(), autoRoute);
          if (block != null) return block;
        }
      }
    }
    return null;
  }
}

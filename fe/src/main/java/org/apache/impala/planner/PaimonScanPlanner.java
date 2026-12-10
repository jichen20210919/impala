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
import org.apache.impala.analysis.MultiAggregateInfo;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.catalog.paimon.FePaimonBranchSupport;
import org.apache.impala.catalog.paimon.FePaimonIncrementalSupport;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonSearchTable;
import org.apache.impala.catalog.paimon.PaimonTimeTravelTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.paimon.PaimonFilePositionSlots;
import org.apache.impala.planner.paimon.PaimonJniReadFilter;
import org.apache.impala.planner.paimon.PaimonNativeHdfsReadEligibility;
import org.apache.impala.planner.paimon.PaimonNativeHdfsReadEligibility.Outcome;
import org.apache.impala.planner.paimon.PaimonNativeHdfsReadEligibility.Result;
import org.apache.impala.planner.paimon.PaimonScanPlanContext;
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
import java.util.Optional;

/**
 * ScanNode factory for Paimon. JNI and paimon-cpp keep {@link PaimonScanNode}.
 * Forced {@code NATIVE_HDFS} uses {@link PaimonNativeHdfsScanNode} for raw
 * Parquet or ORC, including a mix of those formats. A raw scan with deletion
 * vectors is wrapped in {@link PaimonDeleteNode}. When the query references
 * {@code INPUT__FILE__NAME} or {@code FILE__POSITION} and there is no
 * deletion vector, those hidden slots are materialized on the scan.
 * {@code AUTO} selects the HDFS path only when every split is the same raw
 * shape with no deletion vector. Raw files that carry a deletion vector, and
 * any other shape, keep the table-state JNI or paimon-cpp scanner.
 */
public class PaimonScanPlanner {
  private static final Logger LOG = LoggerFactory.getLogger(PaimonScanPlanner.class);

  /** Explain/profile label kept for metadata tests. Execution no longer returns it. */
  public static final String NATIVE_HDFS_NOT_IMPLEMENTED = "not implemented";

  /**
   * Raw files that carry a deletion vector. Forced {@code NATIVE_HDFS} applies
   * them. {@code AUTO} still returns this until deletion vectors are selected
   * from {@code AUTO}.
   */
  public static final String DV_NOT_WIRED =
      PaimonNativeHdfsReadEligibility.DELETION_VECTOR_SUPPORT_DISABLED + ":not-wired";

  private Analyzer analyzer_;
  private PlannerContext ctx_;
  private TableRef tblRef_;
  private List<Expr> conjuncts_;
  private MultiAggregateInfo aggInfo_;

  private FePaimonTable table_;

  public PaimonScanPlanner(Analyzer analyzer, PlannerContext ctx, TableRef paimonTblRef,
      List<Expr> conjuncts, MultiAggregateInfo aggInfo) throws ImpalaException {
    Preconditions.checkState(paimonTblRef.getTable() instanceof FePaimonTable);
    analyzer_ = analyzer;
    ctx_ = ctx;
    tblRef_ = paimonTblRef;
    conjuncts_ = conjuncts;
    aggInfo_ = aggInfo;
    table_ = (FePaimonTable) paimonTblRef.getTable();
  }

  public PlanNode createPaimonScanPlan() throws ImpalaException {
    TPaimonScanTypeMode mode = analyzer_.getQueryOptions().getPaimon_scan_type();
    if (mode == null) mode = TPaimonScanTypeMode.AUTO;
    if (mode == TPaimonScanTypeMode.NATIVE_HDFS) {
      return createNativeHdfsScanPlan(true);
    }
    // AUTO: wholly eligible raw Parquet/ORC with no DV. Anything else delegates.
    if (mode == TPaimonScanTypeMode.AUTO) {
      PlanNode hdfs = createNativeHdfsScanPlan(false);
      if (hdfs != null) return hdfs;
    }
    PaimonScanNode ret = new PaimonScanNode(
        ctx_.getNextNodeId(), tblRef_.getDesc(), conjuncts_, aggInfo_, table_);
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
        /* limit */ -1, /* canPushLimit */ false);
    // allowDv is failClosed: only forced NATIVE_HDFS applies deletion vectors.
    // AUTO still delegates raw+DV to the table-state scanner.
    String block = executionBlockReason((DataTable) apiTable, planCtx, failClosed);
    if (block != null) return blocked(failClosed, block);
    PaimonNativeHdfsScanNode scan = new PaimonNativeHdfsScanNode(
        ctx_.getNextNodeId(), tblRef_, conjuncts_, aggInfo_, table_, planCtx);
    if (scan.hasDeletionVectors()) {
      Preconditions.checkState(failClosed);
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
    LOG.info("Paimon scan of {} uses Impala HDFS Parquet/ORC readers",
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
   * Forced execution is raw Parquet or ORC. Deletion vectors are included only
   * when {@code allowDv} is true. AUTO passes false and delegates. Other
   * outcomes stay fail-closed for forced mode.
   */
  private static String executionBlockReason(DataTable table,
      PaimonScanPlanContext planCtx, boolean allowDv) {
    List<PaimonSplit> splits = planCtx.getPaimonSplits();
    Result result = PaimonNativeHdfsReadEligibility.evaluate(table, splits);
    if (!result.isEligible()) return result.getReason();
    if (result.getOutcome() == Outcome.NATIVE_HDFS_RAW_WITH_DV) {
      if (!allowDv) return DV_NOT_WIRED;
    } else if (result.getOutcome() != Outcome.NATIVE_HDFS_RAW_NO_DV) {
      return "unsupported outcome " + result.getOutcome().name();
    }
    String tableFormat = new CoreOptions(table.options()).fileFormatString();
    String formatBlock = unsupportedRawFormatReason(tableFormat);
    if (formatBlock != null) return formatBlock;
    return unsupportedRawFileReason(splits);
  }

  /**
   * Avro and other formats stay fail-closed. Null or empty format is Parquet.
   * ORC is executed by {@code HdfsOrcScanner}.
   */
  private static String unsupportedRawFormatReason(String format) {
    if (format == null || format.isEmpty()) return null;
    String normalized = format.toLowerCase(Locale.ROOT);
    if ("parquet".equals(normalized) || "orc".equals(normalized)) return null;
    return "UNSUPPORTED_FILE_FORMAT:" + normalized + ":not-wired";
  }

  private static String unsupportedRawFileReason(List<PaimonSplit> splits) {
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
          String block = unsupportedRawFormatReason(raw.format());
          if (block != null) return block;
        }
      }
    }
    return null;
  }
}

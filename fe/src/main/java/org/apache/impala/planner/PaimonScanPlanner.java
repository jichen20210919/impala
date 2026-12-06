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
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.paimon.PaimonHdfsEligibility;
import org.apache.impala.planner.paimon.PaimonMorEligibility;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.impala.thrift.TPaimonScanTypeMode;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * ScanNode factory for Paimon. Builds {@link PaimonHdfsScanNode} when
 * {@code PAIMON_SCAN_TYPE=NATIVE_HDFS}, or under {@code AUTO} when HDFS-eligible;
 * {@link PaimonMorScanNode} when {@code NATIVE_MOR} and eligible; otherwise
 * {@link PaimonScanNode} (paimon-cpp / JNI via {@code PaimonScanRouter}).
 */
public class PaimonScanPlanner {
  private static final Logger LOG = LoggerFactory.getLogger(PaimonScanPlanner.class);

  private final Analyzer analyzer_;
  private final PlannerContext ctx_;
  private final TableRef tblRef_;
  private final List<Expr> conjuncts_;
  private final MultiAggregateInfo aggInfo_;
  private final FePaimonTable table_;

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
      PlanNode hdfs = tryCreateHdfsScanPlan(/* failIfIneligible */ true);
      Preconditions.checkNotNull(hdfs);
      return hdfs;
    }
    if (mode == TPaimonScanTypeMode.NATIVE_MOR) {
      PlanNode mor = tryCreateMorScanPlan(/* failIfIneligible */ true);
      Preconditions.checkNotNull(mor);
      return mor;
    }
    // AUTO prefers Impala HDFS readers when eligible; NATIVE/JNI keep paimon-cpp/JNI.
    // Eligible MOR stays on paimon-cpp/JNI until differential harness asserts parity.
    if (mode == TPaimonScanTypeMode.AUTO) {
      PlanNode hdfs = tryCreateHdfsScanPlan(/* failIfIneligible */ false);
      if (hdfs != null) return hdfs;
    }
    PaimonScanNode ret = new PaimonScanNode(
        ctx_.getNextNodeId(), tblRef_.getDesc(), conjuncts_, aggInfo_, table_);
    ret.init(analyzer_);
    return ret;
  }

  /**
   * Builds an Impala HDFS columnar scan (+ optional {@link PaimonDeleteNode}) when
   * eligible. Returns null when ineligible and {@code failIfIneligible} is false;
   * throws {@link AnalysisException} when ineligible and {@code failIfIneligible}
   * is true ({@code NATIVE_HDFS}).
   */
  private PlanNode tryCreateHdfsScanPlan(boolean failIfIneligible)
      throws ImpalaException {
    String reason = hardIneligibleReason();
    if (reason == null) {
      Table apiTable = table_.getPaimonApiTable();
      if (!(apiTable instanceof DataTable)) {
        reason = "not a DataTable";
      } else {
        List<PaimonSplit> splits = planSplits(apiTable);
        reason = PaimonHdfsEligibility.ineligibleReason(
            (DataTable) apiTable, splits, /* requireUnpartitioned */ false);
        if (reason == null) {
          return buildHdfsScanPlan(splits);
        }
      }
    }
    if (failIfIneligible) {
      throw new AnalysisException(
          "PAIMON_SCAN_TYPE=NATIVE_HDFS is not eligible: " + reason);
    }
    // Phase M1: non-raw dedup tables are MOR candidates; AUTO keeps paimon-cpp/JNI
    // (NATIVE_MOR plans PaimonMorScanNode for forced mode).
    if ("not-raw-convertible".equals(reason)
        && table_.getPaimonApiTable() instanceof DataTable) {
      List<PaimonSplit> splits = planSplits(table_.getPaimonApiTable());
      String morReason = PaimonMorEligibility.ineligibleReason(
          (DataTable) table_.getPaimonApiTable(), splits);
      if (morReason == null) {
        LOG.info("Paimon AUTO scan of {} skips NATIVE_HDFS ({}); MOR candidate ({})",
            table_.getFullName(), reason, PaimonMorEligibility.nativeMorPendingReason());
        return null;
      }
    }
    LOG.info("Paimon AUTO scan of {} skips NATIVE_HDFS ({})",
        table_.getFullName(), reason);
    return null;
  }

  /**
   * Builds {@link PaimonMorScanNode} for dedup-only non-raw splits. Returns null when
   * ineligible and {@code failIfIneligible} is false; throws when force mode fails.
   */
  private PlanNode tryCreateMorScanPlan(boolean failIfIneligible)
      throws ImpalaException {
    String reason = hardIneligibleReason();
    List<PaimonSplit> splits = null;
    if (reason == null) {
      Table apiTable = table_.getPaimonApiTable();
      if (!(apiTable instanceof DataTable)) {
        reason = "not a DataTable";
      } else {
        splits = planSplits(apiTable);
        reason = PaimonMorEligibility.ineligibleReason((DataTable) apiTable, splits);
      }
    }
    if (reason != null) {
      if (failIfIneligible) {
        throw new AnalysisException(
            "PAIMON_SCAN_TYPE=NATIVE_MOR is not eligible: " + reason);
      }
      return null;
    }
    Preconditions.checkNotNull(splits);
    // Synthetic HdfsTable so BE Parquet scanners resolve physical field IDs.
    table_.enableNativeHdfsDescriptor();
    PaimonMorScanNode scan = new PaimonMorScanNode(
        ctx_.getNextNodeId(), tblRef_.getDesc(), conjuncts_, table_, splits);
    scan.init(analyzer_);
    LOG.info("Paimon scan of {} uses Impala-native MOR (deduplicate)",
        table_.getFullName());
    return scan;
  }

  /** Table shapes that can never use NATIVE_HDFS / NATIVE_MOR, independent of splits. */
  private String hardIneligibleReason() {
    if (table_ instanceof PaimonSearchTable) return "search table";
    if (table_ instanceof FePaimonIncrementalSupport) return "incremental read";
    if (table_ instanceof FePaimonBranchSupport) return "branch table";
    return null;
  }

  private PlanNode buildHdfsScanPlan(List<PaimonSplit> splits) throws ImpalaException {
    // Iceberg-style thrift: synthetic HdfsTable with numClusteringCols=0 so
    // partition columns stay materialized and are filled from FbPaimonSplitMetadata.
    table_.enableNativeHdfsDescriptor();
    // Build the scan first so we know whether any file carries a deletion vector;
    // virtual FILE__POSITION slots are only required when DVs are present.
    PaimonHdfsScanNode scan = new PaimonHdfsScanNode(
        ctx_.getNextNodeId(), tblRef_, conjuncts_, aggInfo_, table_, splits);
    if (scan.hasDeletionVectors()) {
      boolean clearFilePathSlot =
          PaimonDeleteNode.addDataVirtualPositionSlots(analyzer_, tblRef_);
      scan.init(analyzer_);
      LOG.info("Paimon scan of {} uses Impala HDFS readers with deletion vectors",
          table_.getFullName());
      return PaimonDeleteNode.create(
          ctx_.getNextNodeId(), scan, analyzer_, clearFilePathSlot);
    }
    scan.init(analyzer_);
    LOG.info("Paimon scan of {} uses Impala HDFS columnar readers",
        table_.getFullName());
    return scan;
  }

  private static List<PaimonSplit> planSplits(Table apiTable) {
    ReadBuilder readBuilder = apiTable.newReadBuilder();
    List<Split> splits = readBuilder.newScan().plan().splits();
    if (splits == null || splits.isEmpty()) return Collections.emptyList();
    return splits.stream().map(PaimonSplit::new).collect(Collectors.toList());
  }
}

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
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.paimon.PaimonNativeHdfsReadEligibility;
import org.apache.impala.planner.paimon.PaimonScanPlanContext;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.impala.thrift.TPaimonScanTypeMode;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;

/**
 * ScanNode factory for Paimon. Shared {@link PaimonScanPlanContext} keeps one
 * split plan for later NATIVE_HDFS eligibility. C03 adds fail-closed plumbing for
 * forced {@code NATIVE_HDFS}; AUTO still uses the existing table-state router.
 */
public class PaimonScanPlanner {
  private static final Logger LOG = LoggerFactory.getLogger(PaimonScanPlanner.class);

  /** Explain/profile label until HDFS eligibility records a precise reason. */
  public static final String NATIVE_HDFS_NOT_IMPLEMENTED =
      "not implemented";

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
    // C04/C05: forced NATIVE_HDFS reports precise eligibility reasons but still
    // does not select an HDFS execution path (no silent JNI/paimon-cpp
    // substitution). File metadata from C05 is not consulted here.
    if (mode == TPaimonScanTypeMode.NATIVE_HDFS) {
      String reason = diagnoseNativeHdfsIneligibility();
      throw new AnalysisException(
          "PAIMON_SCAN_TYPE=NATIVE_HDFS is not eligible: " + reason
              + " (native_hdfs_eligibility_reason=" + reason
              + "; existing_table_state_route=deferred; final_backend=none)");
    }
    // Existing JNI / paimon-cpp path. Split discovery runs once inside init() via
    // PaimonScanPlanContext; later commits inject a preplanned context here for
    // shared eligibility without a second ReadBuilder.plan().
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
   * Runs table/split eligibility without selecting NATIVE_HDFS execution. AUTO still
   * ignores the result and uses the existing table-state router.
   */
  private String diagnoseNativeHdfsIneligibility() {
    Table apiTable = table_.getPaimonApiTable();
    if (!(apiTable instanceof DataTable)) return "not a DataTable";
    PaimonScanPlanContext ctx = PaimonScanPlanContext.plan(apiTable,
        org.apache.impala.planner.paimon.PaimonJniReadFilter.empty(),
        Collections.emptyList(), /* topN */ null, /* limit */ -1,
        /* canPushLimit */ false);
    List<PaimonSplit> splits = ctx.getPaimonSplits();
    String reason = PaimonNativeHdfsReadEligibility.ineligibleReason(
        (DataTable) apiTable, splits);
    // Eligible today still cannot execute until later commits wire the scan node.
    return reason == null ? NATIVE_HDFS_NOT_IMPLEMENTED : reason;
  }
}

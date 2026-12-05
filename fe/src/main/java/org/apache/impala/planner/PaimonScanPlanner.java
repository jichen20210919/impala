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
 * ScanNode factory for Paimon. Builds {@link PaimonScanNode} for JNI/paimon-cpp, or
 * {@link PaimonHdfsScanNode} when {@code PAIMON_SCAN_TYPE=NATIVE_HDFS}.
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
      return createHdfsScanPlan();
    }
    PaimonScanNode ret = new PaimonScanNode(
        ctx_.getNextNodeId(), tblRef_.getDesc(), conjuncts_, aggInfo_, table_);
    ret.init(analyzer_);
    return ret;
  }

  private PlanNode createHdfsScanPlan() throws ImpalaException {
    if (table_ instanceof PaimonSearchTable) {
      throw new AnalysisException(
          "PAIMON_SCAN_TYPE=NATIVE_HDFS is not eligible: search table");
    }
    if (table_ instanceof FePaimonIncrementalSupport) {
      throw new AnalysisException(
          "PAIMON_SCAN_TYPE=NATIVE_HDFS is not eligible: incremental read");
    }
    if (table_ instanceof FePaimonBranchSupport) {
      throw new AnalysisException(
          "PAIMON_SCAN_TYPE=NATIVE_HDFS is not eligible: branch table");
    }
    Table apiTable = table_.getPaimonApiTable();
    if (!(apiTable instanceof DataTable)) {
      throw new AnalysisException(
          "PAIMON_SCAN_TYPE=NATIVE_HDFS is not eligible: not a DataTable");
    }
    List<PaimonSplit> splits = planSplits(apiTable);
    // Phase 3+: partitioned tables are eligible; partition values are stamped
    // per scan range via FbPaimonSplitMetadata.
    String reason = PaimonHdfsEligibility.ineligibleReason(
        (DataTable) apiTable, splits, /* requireUnpartitioned */ false);
    if (reason != null) {
      throw new AnalysisException(
          "PAIMON_SCAN_TYPE=NATIVE_HDFS is not eligible: " + reason);
    }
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

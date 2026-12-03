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
import org.apache.impala.catalog.HdfsPartition;
import org.apache.impala.catalog.HdfsTable;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.paimon.PaimonParquetHdfsScanEligibility;
import org.apache.impala.planner.paimon.PredicateExtractor;
import org.apache.impala.thrift.TPaimonScanTypeMode;
import org.apache.impala.util.paimon.PaimonHdfsScanSupport;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * ScanNode factory for Paimon tables. Tries Layer 2 append-only Parquet
 * {@link PaimonParquetScanNode} first, then falls back to {@link PaimonScanNode}.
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
    PlanNode layer2 = tryCreateAppendOnlyParquetHdfsScan();
    if (layer2 != null) return layer2;
    PaimonScanNode ret = new PaimonScanNode(
        ctx_.getNextNodeId(), tblRef_.getDesc(), conjuncts_, aggInfo_, table_);
    ret.init(analyzer_);
    return ret;
  }

  /**
   * Layer 2: route eligible append-only Parquet Paimon tables through
   * {@link HdfsParquetScanner}. Returns null to keep {@link PaimonScanNode}.
   */
  private PlanNode tryCreateAppendOnlyParquetHdfsScan() {
    TPaimonScanTypeMode mode = analyzer_.getQueryOptions().getPaimon_scan_type();
    if (mode == null) mode = TPaimonScanTypeMode.AUTO;
    // Explicit jni/native keep the legacy PaimonScanNode path for tests/debugging.
    if (mode != TPaimonScanTypeMode.AUTO) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("Skip Paimon Layer 2 HDFS Parquet scan: paimon_scan_type={}", mode);
      }
      return null;
    }

    try {
      Table apiTable = table_.getPaimonApiTable();
      PredicateExtractor.ExtractedPredicates extracted =
          PredicateExtractor.extractPaimonPredicates(
              apiTable, conjuncts_, analyzer_);
      ReadBuilder readBuilder = apiTable.newReadBuilder();
      extracted.getReadFilters().applyTo(apiTable, readBuilder);
      List<Split> splits = readBuilder.newScan().plan().splits();

      String reason = PaimonParquetHdfsScanEligibility.fallbackReason(
          table_, splits, tblRef_.getDesc());
      if (reason != null) {
        if (LOG.isDebugEnabled()) {
          LOG.debug("Skip Paimon Layer 2 HDFS Parquet scan for {}: {}",
              table_.getFullName(), reason);
        }
        return null;
      }

      HdfsTable hdfsTable = (HdfsTable) table_.getFeFsTable();
      Preconditions.checkNotNull(hdfsTable);
      List<HdfsPartition> partitions =
          PaimonHdfsScanSupport.buildPartitionsFromSplits(table_, hdfsTable, splits);
      // Keep Impala conjuncts on the HDFS scan for row filtering. Paimon pushdown is
      // used only to prune splits during planning.
      PaimonParquetScanNode scan = new PaimonParquetScanNode(
          ctx_.getNextNodeId(), tblRef_, conjuncts_, aggInfo_, partitions);
      scan.init(analyzer_);
      return scan;
    } catch (Exception e) {
      LOG.warn("Failed to create Paimon Layer 2 HDFS Parquet scan for {}; "
              + "falling back to PaimonScanNode",
          table_.getFullName(), e);
      return null;
    }
  }
}

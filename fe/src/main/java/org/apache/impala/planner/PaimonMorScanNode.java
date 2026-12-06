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

package org.apache.impala.planner;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TPaimonMorScanNode;
import org.apache.impala.thrift.TPlanNode;
import org.apache.impala.thrift.TPlanNodeType;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.thrift.TScanRange;
import org.apache.impala.thrift.TScanRangeLocation;
import org.apache.impala.thrift.TScanRangeLocationList;
import org.apache.impala.thrift.TScanRangeSpec;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * Impala-native Paimon merge-on-read scan ({@code PAIMON_SCAN_TYPE=NATIVE_MOR}).
 * Each planned {@link DataSplit} stays one merge unit encoded as
 * {@code FbPaimonMergeSplit}; files are ordered runs, not independent HDFS scans.
 * Dedup-only in Phase M1. Physical DVs are attached per file for BE run filtering.
 */
public class PaimonMorScanNode extends ScanNode {
  private final FePaimonTable table_;
  private final List<ByteBuffer> mergeSplits_ = Lists.newArrayList();

  public PaimonMorScanNode(PlanNodeId id, TupleDescriptor desc, List<Expr> conjuncts,
      FePaimonTable table, List<PaimonSplit> splits) {
    super(id, desc, "SCAN PAIMON MOR", new ScanNodeHelperImpl());
    Preconditions.checkNotNull(table);
    Preconditions.checkNotNull(splits);
    table_ = table;
    conjuncts_ = conjuncts;
    long splitId = 0;
    for (PaimonSplit paimonSplit : splits) {
      for (Split split : paimonSplit.getSplit()) {
        Preconditions.checkState(split instanceof DataSplit);
        mergeSplits_.add(PaimonUtil.createFbPaimonMergeSplit(
            table_.getPaimonApiTable(), (DataSplit) split, splitId++));
      }
    }
  }

  @Override
  public void init(Analyzer analyzer) throws ImpalaException {
    conjuncts_ = orderConjunctsByCost(conjuncts_);
    if (!conjuncts_.isEmpty()) analyzer.materializeSlots(conjuncts_);
    computeScanRangeLocations(analyzer);
    computeMemLayout(analyzer);
    computeStats(analyzer);
  }

  private void computeScanRangeLocations(Analyzer analyzer) {
    scanRangeSpecs_ = new TScanRangeSpec();
    // One scheduling range per merge unit so fragments distribute whole splits.
    TNetworkAddress local = new TNetworkAddress("localhost", -1);
    int hostIdx = analyzer.getHostIndex().getOrAddIndex(local);
    for (int i = 0; i < mergeSplits_.size(); ++i) {
      TScanRange scanRange = new TScanRange();
      // Empty hdfs_file_split; BE reads merge_splits from the plan node.
      TScanRangeLocationList locs = new TScanRangeLocationList();
      locs.setScan_range(scanRange);
      locs.addToLocations(new TScanRangeLocation(hostIdx));
      scanRangeSpecs_.addToConcrete_ranges(locs);
    }
  }

  @Override
  public void computeStats(Analyzer analyzer) {
    super.computeStats(analyzer);
    inputCardinality_ = mergeSplits_.isEmpty() ? 0 : -1;
    cardinality_ = inputCardinality_;
    if (cardinality_ >= 0) {
      cardinality_ = applyConjunctsSelectivity(cardinality_);
      cardinality_ = capCardinalityAtLimit(cardinality_);
    }
    numNodes_ = numInstances_ = 1;
    if (scanRangeSpecs_ != null && scanRangeSpecs_.isSetConcrete_ranges()) {
      numNodes_ = numInstances_ =
          Math.max(1, scanRangeSpecs_.getConcrete_rangesSize());
    }
  }

  @Override
  protected void toThrift(TPlanNode msg) {
    msg.node_type = TPlanNodeType.PAIMON_MOR_SCAN_NODE;
    TPaimonMorScanNode mor = new TPaimonMorScanNode();
    for (ByteBuffer split : mergeSplits_) {
      mor.addToMerge_splits(split.duplicate());
    }
    msg.setPaimon_mor_scan_node(mor);
  }

  @Override
  public void computeProcessingCost(TQueryOptions queryOptions) {
    processingCost_ = computeDefaultProcessingCost();
  }

  @Override
  public void computeNodeResourceProfile(TQueryOptions queryOptions) {
    nodeResourceProfile_ = ResourceProfile.noReservation(0);
  }

  @Override
  protected String getNodeExplainString(String prefix, String detailPrefix,
      TExplainLevel detailLevel) {
    StringBuilder output = new StringBuilder();
    output.append(String.format("%s%s:%s [%s]\n", prefix, id_.toString(), displayName_,
        table_.getFullName()));
    if (detailLevel.ordinal() >= TExplainLevel.STANDARD.ordinal()) {
      output.append(detailPrefix)
          .append("merge units: ").append(mergeSplits_.size()).append("\n");
      output.append(detailPrefix).append("merge engine: deduplicate\n");
      if (!conjuncts_.isEmpty()) {
        output.append(detailPrefix).append("predicates: ")
            .append(Expr.getExplainString(conjuncts_, detailLevel)).append("\n");
      }
    }
    return output.toString();
  }
}

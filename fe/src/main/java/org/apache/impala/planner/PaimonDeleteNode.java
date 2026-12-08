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

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.TPaimonDeleteNode;
import org.apache.impala.thrift.TPlanNode;
import org.apache.impala.thrift.TPlanNodeType;
import org.apache.impala.thrift.TQueryOptions;

import com.google.common.base.Preconditions;

/**
 * Single-child filter that drops rows present in a Paimon deletion vector.
 * The child is a {@link PaimonNativeHdfsScanNode}. Output tuple ids are the
 * child's. Conjuncts stay on the scan. Limit is applied on this node when it
 * is the plan root, which is above the scan.
 *
 * <p>Call {@code PaimonFilePositionSlots.addHiddenSlots} before the scan's
 * {@code init}, then {@link #create}. Skip the wrapper when no file carries
 * a deletion vector.
 */
public class PaimonDeleteNode extends PlanNode {
  // If true, the backend nulls INPUT__FILE__NAME on output rows. Set only when
  // this planner materialized that slot and nothing above references it.
  private final boolean clearFilePathSlot_;

  private PaimonDeleteNode(PlanNodeId id, PlanNode dataScan, boolean clearFilePathSlot) {
    super(id, "PAIMON DELETE");
    Preconditions.checkNotNull(dataScan);
    Preconditions.checkState(!dataScan.getTupleIds().isEmpty(),
        "Paimon delete child has no output tuples");
    clearFilePathSlot_ = clearFilePathSlot;
    addChild(dataScan);
    // Conjuncts stay on the scan. This node only applies deletion vectors.
    Preconditions.checkState(conjuncts_.isEmpty());
    computeTupleIds();
  }

  /**
   * Builds a delete filter over {@code dataScan}. {@code dataScan} must already
   * be initialized. {@code clearFilePathSlot} is the return value of
   * {@code PaimonFilePositionSlots.addHiddenSlots}.
   */
  public static PaimonDeleteNode create(PlanNodeId id, PlanNode dataScan,
      Analyzer analyzer, boolean clearFilePathSlot) throws ImpalaException {
    PaimonDeleteNode node = new PaimonDeleteNode(id, dataScan, clearFilePathSlot);
    node.init(analyzer);
    return node;
  }

  @Override
  public void computeTupleIds() {
    clearTupleIds();
    tblRefIds_.addAll(getChild(0).getTblRefIds());
    tupleIds_.addAll(getChild(0).getTupleIds());
    nullableTupleIds_.addAll(getChild(0).getNullableTupleIds());
  }

  @Override
  public void init(Analyzer analyzer) throws ImpalaException {
    // Do not assign conjuncts. Predicates stay on the data scan; this node
    // only drops deleted positions.
    Preconditions.checkState(conjuncts_.isEmpty());
    computeHboOperandQualifierMap(analyzer);
    computeStats(analyzer);
    validateCardinality();
    createDefaultSmap(analyzer);
  }

  @Override
  public void computeStats(Analyzer analyzer) {
    super.computeStats(analyzer);
    // Deletion vectors only remove rows. The child cardinality is an upper
    // bound; per-file cardinalities are not known on this node.
    cardinality_ = getChild(0).cardinality_;
    cardinality_ = capCardinalityAtLimit(cardinality_);
  }

  @Override
  public void computeProcessingCost(TQueryOptions queryOptions) {
    processingCost_ = computeDefaultProcessingCost();
  }

  @Override
  public void computeNodeResourceProfile(TQueryOptions queryOptions) {
    // Bitmap bytes depend on the deletion vectors attached to scan ranges,
    // which are not available here. The node does not reserve buffer-pool
    // memory; IO buffers are temporary.
    nodeResourceProfile_ = ResourceProfile.noReservation(0);
  }

  @Override
  protected void toThrift(TPlanNode msg) {
    msg.node_type = TPlanNodeType.PAIMON_DELETE_NODE;
    TPaimonDeleteNode deleteNode = new TPaimonDeleteNode();
    deleteNode.setClear_file_path_slot(clearFilePathSlot_);
    msg.setPaimon_delete_node(deleteNode);
  }

  @Override
  protected String getNodeExplainString(String prefix, String detailPrefix,
      TExplainLevel detailLevel) {
    StringBuilder output = new StringBuilder();
    output.append(String.format("%s%s:%s\n", prefix, id_.toString(), displayName_));
    if (detailLevel.ordinal() >= TExplainLevel.EXTENDED.ordinal()
        && clearFilePathSlot_) {
      output.append(detailPrefix + "clear file path slot\n");
    }
    return output.toString();
  }
}

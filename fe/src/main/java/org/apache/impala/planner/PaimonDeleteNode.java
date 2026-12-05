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

import java.util.List;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Path;
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.catalog.ColumnStats;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.VirtualColumn;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.TPaimonDeleteNode;
import org.apache.impala.thrift.TPlanNode;
import org.apache.impala.thrift.TPlanNodeType;
import org.apache.impala.thrift.TQueryOptions;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

/**
 * Single-child filter that drops rows present in a Paimon deletion vector.
 * v1 does not scan a position-delete file. The child is the data scan
 * ({@link PaimonHdfsScanNode}). Output tuple ids are the child's.
 *
 * <p>From {@link PaimonScanPlanner}, before the scan is initialized:
 * <pre>
 * boolean clearFilePathSlot =
 *     PaimonDeleteNode.addDataVirtualPositionSlots(analyzer, tblRef);
 * PaimonHdfsScanNode scan = new PaimonHdfsScanNode(...);
 * scan.init(analyzer);
 * return PaimonDeleteNode.create(
 *     ctx.getNextNodeId(), scan, analyzer, clearFilePathSlot);
 * </pre>
 * Skip the wrapper when no scan range carries a deletion vector, and skip
 * {@code addDataVirtualPositionSlots} in that case as well.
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
   * {@link #addDataVirtualPositionSlots}.
   */
  public static PaimonDeleteNode create(PlanNodeId id, PlanNode dataScan,
      Analyzer analyzer, boolean clearFilePathSlot) throws ImpalaException {
    PaimonDeleteNode node = new PaimonDeleteNode(id, dataScan, clearFilePathSlot);
    node.init(analyzer);
    return node;
  }

  /**
   * Adds INPUT__FILE__NAME and FILE__POSITION to the data scan tuple. The
   * delete node uses them to probe deletion bitmaps.
   *
   * <p>Call this before the data scan node's {@code init} so the slots are
   * included in the scan tuple layout.
   *
   * @return true when INPUT__FILE__NAME was not registered yet, so the
   *     planner materialized it only for deletion-vector filtering
   */
  public static boolean addDataVirtualPositionSlots(Analyzer analyzer, TableRef tblRef)
      throws AnalysisException {
    List<String> rawPath = Lists.newArrayList(
        tblRef.getUniqueAlias(), VirtualColumn.INPUT_FILE_NAME.getName());

    // If we are inside a semi-join, make the tuple visible so that paths in
    // the tuple can be resolved in it. See IMPALA-13888.
    boolean isSemiJoined = analyzer.isSemiJoined(tblRef.getId());
    if (isSemiJoined) analyzer.setVisibleSemiJoinedTuple(tblRef.getId());

    // Assume that if the slot was not registered during analysis then this is
    // the only place it is used, so it is safe to NULL out the file path slot
    // after delete processing.
    Path resolvedPath;
    try {
      resolvedPath = analyzer.resolvePath(rawPath, Path.PathType.SLOT_REF);
    } catch (TableLoadingException e) {
      throw new IllegalStateException(e);
    }
    Preconditions.checkNotNull(resolvedPath, "resolvedPath is null");
    boolean filePathCreatedByPlanner = analyzer.getSlotDescriptor(resolvedPath) == null;
    // addSlotRefToDesc() reuses an existing slot and always marks it
    // materialized, which deletion-vector filtering requires.
    SlotDescriptor fileNameSlotDesc =
        SingleNodePlanner.addSlotRefToDesc(analyzer, rawPath);
    ColumnStats nameStats = new ColumnStats(Type.STRING);
    nameStats.setNumNulls(0);
    fileNameSlotDesc.setStats(nameStats);

    rawPath = Lists.newArrayList(
        tblRef.getUniqueAlias(), VirtualColumn.FILE_POSITION.getName());
    SlotDescriptor filePosSlotDesc =
        SingleNodePlanner.addSlotRefToDesc(analyzer, rawPath);
    ColumnStats posStats = new ColumnStats(Type.BIGINT);
    posStats.setNumNulls(0);
    filePosSlotDesc.setStats(posStats);

    if (isSemiJoined) analyzer.setVisibleSemiJoinedTuple(null);
    return filePathCreatedByPlanner;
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

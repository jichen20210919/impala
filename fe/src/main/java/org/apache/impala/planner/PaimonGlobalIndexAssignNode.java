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

import org.apache.commons.lang3.SerializationUtils;
import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.SlotId;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.TPaimonGlobalIndexAssignNode;
import org.apache.impala.thrift.TPlanNode;
import org.apache.impala.thrift.TPlanNodeType;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

/**
 * Per-fragment {@code GlobalIndexAssigner} for DISTRIBUTED cross-partition KEY_DYNAMIC
 * inserts. Sits on the trimmed-PK exchange consumer. Phase 2: BE JNI runs Paimon's
 * assigner; until then the exec node passes rows through unchanged.
 */
public class PaimonGlobalIndexAssignNode extends PlanNode {
  private final FePaimonTable table_;
  private final SlotId recordKindSlotId_;
  private final SlotId assignedBucketSlotId_;
  private final byte[] jniTblObj_;

  public PaimonGlobalIndexAssignNode(PlanNodeId id, PlanNode child, FePaimonTable table,
      SlotId recordKindSlotId, SlotId assignedBucketSlotId) {
    super(id, child.getTupleIds(), "PAIMON GLOBAL INDEX ASSIGN");
    table_ = Preconditions.checkNotNull(table);
    recordKindSlotId_ = Preconditions.checkNotNull(recordKindSlotId);
    assignedBucketSlotId_ = Preconditions.checkNotNull(assignedBucketSlotId);
    addChild(child);
    Table apiTable = table.getPaimonApiTable();
    Preconditions.checkState(apiTable instanceof FileStoreTable);
    jniTblObj_ = SerializationUtils.serialize(apiTable);
  }

  @Override
  public void init(Analyzer analyzer) throws ImpalaException {
    Preconditions.checkState(conjuncts_.isEmpty());
    createDefaultSmap(analyzer);
    computeStats(analyzer);
    computeTupleIds();
  }

  @Override
  public void computeTupleIds() {
    clearTupleIds();
    tblRefIds_.addAll(getChild(0).getTblRefIds());
    tupleIds_.addAll(getChild(0).getTupleIds());
    nullableTupleIds_.addAll(getChild(0).getNullableTupleIds());
  }

  @Override
  public void computeStats(Analyzer analyzer) {
    avgRowSize_ = getChild(0).getAvgRowSize();
    cardinality_ = getChild(0).cardinality_;
    numInstances_ = getChild(0).numInstances_;
  }

  @Override
  public void computeProcessingCost(TQueryOptions queryOptions) {
    processingCost_ = getChild(0).processingCost_;
  }

  @Override
  public void computeNodeResourceProfile(TQueryOptions queryOptions) {
    // JNI assigner state is accounted on the backend when implemented.
    nodeResourceProfile_ = ResourceProfile.noReservation(0);
  }

  @Override
  protected void toThrift(TPlanNode msg) {
    msg.node_type = TPlanNodeType.PAIMON_GLOBAL_INDEX_ASSIGN_NODE;
    TPaimonGlobalIndexAssignNode assignNode = new TPaimonGlobalIndexAssignNode();
    assignNode.setJni_tbl_obj(jniTblObj_);
    assignNode.setRecord_kind_slot_id(recordKindSlotId_.asInt());
    assignNode.setAssigned_bucket_slot_id(assignedBucketSlotId_.asInt());
    msg.setPaimon_global_index_assign_node(assignNode);
  }

  @Override
  protected String getNodeExplainString(String prefix, String detailPrefix,
      TExplainLevel detailLevel) {
    return String.format("%s%s:%s [%s]\n", prefix, id_.toString(), displayName_,
        table_.getFullName());
  }

  static SlotDescriptor findCrossPartitionRecordKindSlot(TupleDescriptor tupleDesc) {
    for (SlotDescriptor slot : tupleDesc.getSlots()) {
      if (PaimonCrossPartitionInsertPlanner.RECORD_KIND_SLOT_LABEL.equals(
          slot.getLabel())) {
        return slot;
      }
    }
    return null;
  }
}
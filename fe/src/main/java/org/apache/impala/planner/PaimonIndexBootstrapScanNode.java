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

import java.util.ArrayList;
import java.util.List;

import org.apache.commons.lang3.SerializationUtils;
import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.SlotId;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.analysis.TupleId;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.TPaimonIndexBootstrapScanNode;
import org.apache.impala.thrift.TPlanNode;
import org.apache.impala.thrift.TPlanNodeType;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataField;

/**
 * Leaf plan node that streams {@code IndexBootstrap} KEY_PART records for
 * cross-partition KEY_DYNAMIC inserts.
 */
public class PaimonIndexBootstrapScanNode extends PlanNode {
  private final FePaimonTable table_;
  private final List<Integer> dataColumnSlotIds_;
  private final SlotId assignedBucketSlotId_;
  private final byte[] jniTblObj_;

  public PaimonIndexBootstrapScanNode(PlanNodeId id, TupleId tupleId, FePaimonTable table,
      TupleDescriptor tupleDesc, SlotId assignedBucketSlotId) {
    super(id, tupleId.asList(), "PAIMON INDEX BOOTSTRAP");
    table_ = Preconditions.checkNotNull(table);
    assignedBucketSlotId_ = Preconditions.checkNotNull(assignedBucketSlotId);
    dataColumnSlotIds_ = buildDataColumnSlotIds(table, tupleDesc);
    Table apiTable = table.getPaimonApiTable();
    Preconditions.checkState(apiTable instanceof FileStoreTable);
    jniTblObj_ = SerializationUtils.serialize(apiTable);
  }

  @Override
  public void init(Analyzer analyzer) throws ImpalaException {
    Preconditions.checkState(conjuncts_.isEmpty());
    for (TupleId id : tupleIds_) {
      analyzer.getTupleDesc(id).setIsMaterialized(true);
    }
    computeMemLayout(analyzer);
    computeStats(analyzer);
    createDefaultSmap(analyzer);
  }

  @Override
  public void computeStats(Analyzer analyzer) {
    avgRowSize_ = 0;
    cardinality_ = -1;
    numInstances_ = Math.max(1, numNodes_);
  }

  @Override
  public void computeProcessingCost(TQueryOptions queryOptions) {
    processingCost_ = ProcessingCost.zero();
  }

  @Override
  public void computeNodeResourceProfile(TQueryOptions queryOptions) {
    nodeResourceProfile_ = ResourceProfile.noReservation(0);
  }

  @Override
  protected void toThrift(TPlanNode msg) {
    msg.node_type = TPlanNodeType.PAIMON_INDEX_BOOTSTRAP_SCAN_NODE;
    TPaimonIndexBootstrapScanNode scanNode = new TPaimonIndexBootstrapScanNode();
    scanNode.setJni_tbl_obj(jniTblObj_);
    scanNode.setData_column_slot_ids(dataColumnSlotIds_);
    scanNode.setNum_assigners(Math.max(1, numInstances_));
    scanNode.setAssigned_bucket_slot_id(assignedBucketSlotId_.asInt());
    msg.setPaimon_index_bootstrap_scan_node(scanNode);
  }

  @Override
  protected String getNodeExplainString(String prefix, String detailPrefix,
      TExplainLevel detailLevel) {
    return String.format("%s%s:%s [%s]\n", prefix, id_.toString(), displayName_,
        table_.getFullName());
  }

  private static List<Integer> buildDataColumnSlotIds(
      FePaimonTable feTable, TupleDescriptor tupleDesc) {
    FileStoreTable paimonTable =
        org.apache.impala.catalog.paimon.PaimonWriteUtil.getFileStoreTable(feTable);
    List<Integer> slotIds = new ArrayList<>();
    for (DataField field : paimonTable.rowType().getFields()) {
      String name = field.name().toLowerCase();
      SlotDescriptor match = null;
      for (SlotDescriptor slot : tupleDesc.getSlots()) {
        if (isCrossPartitionMetadataSlot(slot)) continue;
        Column col = slot.getColumn();
        if (col != null && col.getName().equalsIgnoreCase(name)) {
          match = slot;
          break;
        }
      }
      Preconditions.checkNotNull(match, "missing bootstrap slot for Paimon field %s", name);
      slotIds.add(match.getId().asInt());
    }
    return slotIds;
  }

  private static boolean isCrossPartitionMetadataSlot(SlotDescriptor slot) {
    String label = slot.getLabel();
    return PaimonCrossPartitionInsertPlanner.RECORD_KIND_SLOT_LABEL.equals(label)
        || PaimonCrossPartitionInsertPlanner.ASSIGNED_BUCKET_SLOT_LABEL.equals(label)
        || PaimonCrossPartitionInsertPlanner.VALUE_KIND_SLOT_LABEL.equals(label);
  }
}
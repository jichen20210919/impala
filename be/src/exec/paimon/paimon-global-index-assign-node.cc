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

#include "exec/paimon/paimon-global-index-assign-node.h"

#include "exec/exec-node-util.h"
#include "gen-cpp/PlanNodes_types.h"
#include "runtime/descriptors.h"
#include "runtime/raw-value.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-state.h"
#include "runtime/tuple-row.h"
#include "runtime/tuple.h"
#include "util/runtime-profile-counters.h"

#include "common/names.h"

namespace impala {

namespace {

constexpr int8_t RECORD_KIND_ROW = 0;
constexpr int8_t RECORD_KIND_KEY_PART = 1;
// Placeholder until JNI GlobalIndexAssigner sets the real bucket.
constexpr int32_t PLACEHOLDER_BUCKET = 0;

} // namespace

Status PaimonGlobalIndexAssignPlanNode::Init(
    const TPlanNode& tnode, FragmentState* state) {
  DCHECK(tnode.__isset.paimon_global_index_assign_node);
  const TPaimonGlobalIndexAssignNode& assign_node =
      tnode.paimon_global_index_assign_node;
  record_kind_slot_id_ = assign_node.record_kind_slot_id;
  if (assign_node.__isset.assigned_bucket_slot_id) {
    assigned_bucket_slot_id_ = assign_node.assigned_bucket_slot_id;
  }
  return PlanNode::Init(tnode, state);
}

Status PaimonGlobalIndexAssignPlanNode::CreateExecNode(
    RuntimeState* state, ExecNode** node) const {
  ObjectPool* pool = state->obj_pool();
  *node = pool->Add(new PaimonGlobalIndexAssignNode(pool, *this, state->desc_tbl()));
  return Status::OK();
}

PaimonGlobalIndexAssignNode::PaimonGlobalIndexAssignNode(ObjectPool* pool,
    const PaimonGlobalIndexAssignPlanNode& pnode, const DescriptorTbl& descs)
    : ExecNode(pool, pnode, descs) {}

Status PaimonGlobalIndexAssignNode::Prepare(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  RETURN_IF_ERROR(ExecNode::Prepare(state));

  const auto& pnode = static_cast<const PaimonGlobalIndexAssignPlanNode&>(plan_node_);
  DCHECK_EQ(1, row_desc()->tuple_descriptors().size());
  const TupleDescriptor* tuple_desc = row_desc()->tuple_descriptors()[0];
  for (SlotDescriptor* slot : tuple_desc->slots()) {
    if (slot->id() == pnode.record_kind_slot_id_) record_kind_slot_ = slot;
    if (pnode.assigned_bucket_slot_id_ != TSlotId(-1)
        && slot->id() == pnode.assigned_bucket_slot_id_) {
      assigned_bucket_slot_ = slot;
    }
  }
  if (record_kind_slot_ == nullptr) {
    return Status("Paimon global index assign node missing record-kind slot");
  }
  if (assigned_bucket_slot_ == nullptr) {
    return Status("Paimon global index assign node missing assigned-bucket slot");
  }
  if (!assigned_bucket_slot_->type().IsIntegerType()) {
    return Status("Assigned bucket slot must be an integer type");
  }

  key_part_rows_filtered_counter_ =
      ADD_COUNTER(runtime_profile_, "KeyPartRowsFiltered", TUnit::UNIT);
  rows_emitted_counter_ = ADD_COUNTER(runtime_profile_, "RowsEmitted", TUnit::UNIT);
  return Status::OK();
}

Status PaimonGlobalIndexAssignNode::Open(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedOpenEventAdder ea(this);
  RETURN_IF_ERROR(ExecNode::Open(state));
  child_row_batch_.reset(
      new RowBatch(child(0)->row_desc(), state->batch_size(), mem_tracker()));
  RETURN_IF_ERROR(child(0)->Open(state));
  return Status::OK();
}

int8_t PaimonGlobalIndexAssignNode::RecordKind(TupleRow* row) const {
  DCHECK(record_kind_slot_ != nullptr);
  Tuple* tuple = row->GetTuple(record_kind_slot_->parent_tuple_idx());
  DCHECK(tuple != nullptr);
  void* slot =
      reinterpret_cast<uint8_t*>(tuple) + record_kind_slot_->tuple_offset();
  int8_t value = 0;
  RawValue::Read(&value, slot, record_kind_slot_->type(), nullptr);
  return value;
}

void PaimonGlobalIndexAssignNode::SetAssignedBucket(
    TupleRow* row, int32_t bucket) const {
  DCHECK(assigned_bucket_slot_ != nullptr);
  Tuple* tuple = row->GetTuple(assigned_bucket_slot_->parent_tuple_idx());
  DCHECK(tuple != nullptr);
  void* slot =
      reinterpret_cast<uint8_t*>(tuple) + assigned_bucket_slot_->tuple_offset();
  RawValue::Write(&bucket, slot, assigned_bucket_slot_->type(), nullptr);
  tuple->SetNotNull(assigned_bucket_slot_->null_indicator_offset());
}

Status PaimonGlobalIndexAssignNode::FilterChildBatch(RowBatch* out, int* added) {
  DCHECK(!out->AtCapacity());
  *added = 0;
  const int max_rows = out->capacity() - out->num_rows();
  if (max_rows == 0) return Status::OK();

  while (child_row_idx_ < child_row_batch_->num_rows() && *added < max_rows) {
    TupleRow* src = child_row_batch_->GetRow(child_row_idx_++);
    const int8_t kind = RecordKind(src);
    if (kind == RECORD_KIND_KEY_PART) {
      COUNTER_ADD(key_part_rows_filtered_counter_, 1);
      continue;
    }
    if (kind != RECORD_KIND_ROW) {
      return Status(Substitute(
          "Unexpected Paimon cross-partition record kind: $0", static_cast<int>(kind)));
    }
    TupleRow* dst = out->GetRow(out->AddRow());
    out->CopyRow(src, dst);
    SetAssignedBucket(dst, PLACEHOLDER_BUCKET);
    ++(*added);
  }
  return Status::OK();
}

Status PaimonGlobalIndexAssignNode::GetNext(
    RuntimeState* state, RowBatch* row_batch, bool* eos) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedGetNextEventAdder ea(this, eos);
  RETURN_IF_ERROR(ExecDebugAction(TExecNodePhase::GETNEXT, state));
  DCHECK(child_row_batch_ != nullptr);
  DCHECK(!row_batch->AtCapacity());

  if (ReachedLimit()) {
    *eos = true;
    return Status::OK();
  }

  *eos = false;
  const int num_rows_before = row_batch->num_rows();
  do {
    RETURN_IF_CANCELLED(state);
    RETURN_IF_ERROR(QueryMaintenance(state));
    const bool child_batch_done = child_row_batch_->num_rows() == 0
        || child_row_idx_ == child_row_batch_->num_rows();
    if (child_batch_done) {
      if (child_row_batch_->num_rows() > 0) {
        child_row_batch_->TransferResourceOwnership(row_batch);
      }
      child_row_idx_ = 0;
      child_row_batch_->Reset();
      if (row_batch->AtCapacity()) break;
      if (child_eos_) {
        *eos = true;
        break;
      }
      RETURN_IF_ERROR(child(0)->GetNext(state, child_row_batch_.get(), &child_eos_));
      if (child_row_batch_->num_rows() == 0) continue;
    }

    int added = 0;
    RETURN_IF_ERROR(FilterChildBatch(row_batch, &added));
    row_batch->CommitRows(added);
    if (limit_ != -1) {
      const int64_t produced = row_batch->num_rows() - num_rows_before;
      const int64_t room = limit_ - rows_returned();
      if (produced >= room) {
        if (produced > room) {
          row_batch->set_num_rows(num_rows_before + static_cast<int>(room));
        }
        *eos = true;
        child_row_batch_->TransferResourceOwnership(row_batch);
        break;
      }
    }
  } while (!*eos && !row_batch->AtCapacity());

  const int produced = row_batch->num_rows() - num_rows_before;
  IncrementNumRowsReturned(produced);
  COUNTER_ADD(rows_emitted_counter_, produced);
  COUNTER_SET(rows_returned_counter_, rows_returned());
  return Status::OK();
}

void PaimonGlobalIndexAssignNode::Close(RuntimeState* state) {
  if (is_closed()) return;
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  child_row_batch_.reset();
  child(0)->Close(state);
  ExecNode::Close(state);
}

} // namespace impala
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

#include "exec/paimon/paimon-index-bootstrap-scan-node.h"

#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>

#include "exec/arrow-converter.h"
#include "exec/exec-node-util.h"
#include "gen-cpp/PlanNodes_types.h"
#include "runtime/raw-value.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-state.h"
#include "runtime/tuple-row.h"
#include "runtime/tuple.h"
#include "util/jni-util.h"
#include "util/runtime-profile-counters.h"

#include "common/names.h"

namespace impala {

namespace {

Status FromArrowStatus(const arrow::Status& st) {
  DCHECK(!st.ok());
  return Status("Paimon index bootstrap scan: " + st.ToString());
}

Status BuildArrowDataSlotIndices(const TupleDescriptor* tuple_desc,
    const std::vector<TSlotId>& data_column_slot_ids, vector<int>* arrow_slot_indices) {
  arrow_slot_indices->clear();
  arrow_slot_indices->reserve(data_column_slot_ids.size());
  for (TSlotId sid : data_column_slot_ids) {
    const vector<SlotDescriptor*>& slots = tuple_desc->slots();
    int slot_idx = -1;
    for (int i = 0; i < static_cast<int>(slots.size()); ++i) {
      if (slots[i]->id() == SlotId(sid)) {
        slot_idx = i;
        break;
      }
    }
    if (slot_idx < 0) {
      return Status(Substitute("Invalid Paimon data column slot id $0", sid));
    }
    arrow_slot_indices->push_back(slot_idx);
  }
  return Status::OK();
}

} // namespace

Status PaimonIndexBootstrapScanPlanNode::Init(
    const TPlanNode& tnode, FragmentState* state) {
  DCHECK(tnode.__isset.paimon_index_bootstrap_scan_node);
  const TPaimonIndexBootstrapScanNode& scan_node =
      tnode.paimon_index_bootstrap_scan_node;
  jni_tbl_obj_.assign(scan_node.jni_tbl_obj.begin(), scan_node.jni_tbl_obj.end());
  if (scan_node.__isset.data_column_slot_ids) {
    data_column_slot_ids_ = scan_node.data_column_slot_ids;
  }
  if (scan_node.__isset.assigned_bucket_slot_id) {
    assigned_bucket_slot_id_ = scan_node.assigned_bucket_slot_id;
  }
  if (scan_node.__isset.num_assigners) {
    num_assigners_ = scan_node.num_assigners;
  }
  return PlanNode::Init(tnode, state);
}

Status PaimonIndexBootstrapScanPlanNode::CreateExecNode(
    RuntimeState* state, ExecNode** node) const {
  ObjectPool* pool = state->obj_pool();
  *node = pool->Add(new PaimonIndexBootstrapScanNode(pool, *this, state->desc_tbl()));
  return Status::OK();
}

Status PaimonIndexBootstrapScanNode::InitJNI() {
  JNIEnv* env = JniUtil::GetJNIEnv();
  if (env == nullptr) return Status("Failed to get/create JVM");
  RETURN_IF_ERROR(JniUtil::GetGlobalClassRef(env,
      "org/apache/impala/util/paimon/PaimonIndexBootstrapJniScanner", &scanner_jni_cl_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, scanner_jni_cl_, "<init>", "([BI)V",
      &scanner_jni_ctor_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, scanner_jni_cl_, "open", "(II)V",
      &scanner_jni_open_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, scanner_jni_cl_, "getNextBatch",
      "([J[II)I", &scanner_jni_get_next_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(
      env, scanner_jni_cl_, "close", "()V", &scanner_jni_close_));
  return Status::OK();
}

PaimonIndexBootstrapScanNode::PaimonIndexBootstrapScanNode(ObjectPool* pool,
    const PaimonIndexBootstrapScanPlanNode& pnode, const DescriptorTbl& descs)
    : ExecNode(pool, pnode, descs) {}

Status PaimonIndexBootstrapScanNode::Prepare(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  RETURN_IF_ERROR(ExecNode::Prepare(state));

  const auto& pnode =
      static_cast<const PaimonIndexBootstrapScanPlanNode&>(plan_node_);
  num_assigners_ = std::max(1, pnode.num_assigners_);
  if (pnode.jni_tbl_obj_.empty()) {
    return Status("Paimon index bootstrap scan missing jni_tbl_obj");
  }
  DCHECK_EQ(1, row_desc()->tuple_descriptors().size());
  const TupleDescriptor* tuple_desc = row_desc()->tuple_descriptors()[0];
  if (pnode.assigned_bucket_slot_id_ != TSlotId(-1)) {
    assigned_bucket_slot_ =
        state->desc_tbl().GetSlotDescriptor(SlotId(pnode.assigned_bucket_slot_id_));
  }
  if (assigned_bucket_slot_ == nullptr) {
    return Status("Paimon index bootstrap scan missing assigned-bucket slot");
  }

  RETURN_IF_ERROR(BuildArrowDataSlotIndices(tuple_desc, pnode.data_column_slot_ids_,
      &arrow_data_slot_indices_));
  if (arrow_data_slot_indices_.empty()) {
    return Status("Paimon index bootstrap scan missing data column slot ids");
  }
  arrow_converter_.reset(
      new ArrowToTupleConverter(tuple_desc, arrow_data_slot_indices_));
  RETURN_IF_ERROR(arrow_converter_->Init(state));

  scan_timer_ = ADD_TIMER(runtime_profile_, "BootstrapScanTime");
  rows_emitted_counter_ = ADD_COUNTER(runtime_profile_, "RowsEmitted", TUnit::UNIT);
  return Status::OK();
}

Status PaimonIndexBootstrapScanNode::Open(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedOpenEventAdder ea(this);
  RETURN_IF_ERROR(ExecNode::Open(state));

  const auto& pnode =
      static_cast<const PaimonIndexBootstrapScanPlanNode&>(plan_node_);
  JNIEnv* env = JniUtil::GetJNIEnv();
  jbyteArray jtbl = env->NewByteArray(pnode.jni_tbl_obj_.size());
  RETURN_ERROR_IF_EXC(env);
  env->SetByteArrayRegion(jtbl, 0, pnode.jni_tbl_obj_.size(),
      reinterpret_cast<const jbyte*>(pnode.jni_tbl_obj_.data()));
  RETURN_ERROR_IF_EXC(env);
  jobject scanner = env->NewObject(scanner_jni_cl_, scanner_jni_ctor_, jtbl,
      static_cast<jint>(state->batch_size()));
  env->DeleteLocalRef(jtbl);
  RETURN_ERROR_IF_EXC(env);
  RETURN_IF_ERROR(JniUtil::LocalToGlobalRef(env, scanner, &j_scanner_));
  env->DeleteLocalRef(scanner);

  const int assign_id = state->instance_ctx().per_fragment_instance_idx % num_assigners_;
  env->CallVoidMethod(j_scanner_, scanner_jni_open_, num_assigners_, assign_id);
  RETURN_ERROR_IF_EXC(env);
  return Status::OK();
}

Status PaimonIndexBootstrapScanNode::FillBatch(
    RuntimeState* state, RowBatch* row_batch, int* added) {
  *added = 0;
  if (scan_eos_ && pending_arrow_batch_ == nullptr) return Status::OK();

  const int capacity = row_batch->capacity() - row_batch->num_rows();
  if (capacity == 0) return Status::OK();

  while (*added < capacity) {
    if (pending_arrow_batch_ != nullptr) {
      const int pending_rows = pending_arrow_batch_->num_rows() - pending_row_idx_;
      const int to_copy = std::min(capacity - *added, pending_rows);
      int64_t tuple_buffer_size;
      uint8_t* tuple_buffer;
      RETURN_IF_ERROR(row_batch->ResizeAndAllocateTupleBuffer(
          state, &tuple_buffer_size, &tuple_buffer));
      const TupleDescriptor* out_tuple_desc =
          row_desc()->tuple_descriptors()[0];
      const int tuple_size = out_tuple_desc->byte_size();
      const int row_base = row_batch->AddRows(to_copy);
      for (int i = 0; i < to_copy; ++i) {
        TupleRow* out_row = row_batch->GetRow(row_base + i);
        out_row->SetTuple(0, reinterpret_cast<Tuple*>(
            tuple_buffer + i * tuple_size));
      }
      uint8_t* tuple_mem = tuple_buffer;
      RETURN_IF_ERROR(arrow_converter_->ConvertSlots(*pending_arrow_batch_,
          pending_row_idx_, pending_row_idx_ + to_copy, tuple_mem, expr_results_pool(),
          arrow_data_slot_indices_, /*clear_tuples=*/true));

      for (int i = 0; i < to_copy; ++i) {
        TupleRow* out_row = row_batch->GetRow(row_base + i);
        const int32_t bucket = pending_buckets_[pending_row_idx_ + i];
        Tuple* bucket_tuple = out_row->GetTuple(0);
        RawValue::Write(&bucket, bucket_tuple, assigned_bucket_slot_, nullptr);
        bucket_tuple->SetNotNull(assigned_bucket_slot_->null_indicator_offset());
      }
      pending_row_idx_ += to_copy;
      *added += to_copy;
      if (pending_row_idx_ >= pending_arrow_batch_->num_rows()) {
        pending_arrow_batch_.reset();
        pending_buckets_.clear();
        pending_row_idx_ = 0;
      }
      continue;
    }

    if (scan_eos_) return Status::OK();

    JNIEnv* env = JniUtil::GetJNIEnv();
    jlongArray jaddrs = nullptr;
    jintArray jbuckets = nullptr;
    {
      SCOPED_TIMER(scan_timer_);
      jaddrs = env->NewLongArray(3);
      jbuckets = env->NewIntArray(capacity);
      RETURN_ERROR_IF_EXC(env);
      const int drained = env->CallIntMethod(j_scanner_, scanner_jni_get_next_,
          jaddrs, jbuckets, capacity);
      RETURN_ERROR_IF_EXC(env);
      if (drained <= 0) {
        scan_eos_ = true;
        env->DeleteLocalRef(jaddrs);
        env->DeleteLocalRef(jbuckets);
        return Status::OK();
      }
      jlong addr_buf[3];
      env->GetLongArrayRegion(jaddrs, 0, 3, addr_buf);
      pending_buckets_.resize(drained);
      env->GetIntArrayRegion(jbuckets, 0, drained,
          reinterpret_cast<jint*>(pending_buckets_.data()));
      env->DeleteLocalRef(jaddrs);
      env->DeleteLocalRef(jbuckets);

      auto import_result = arrow::ImportRecordBatch(
          reinterpret_cast<struct ArrowArray*>(addr_buf[1]),
          reinterpret_cast<struct ArrowSchema*>(addr_buf[0]));
      if (!import_result.ok()) return FromArrowStatus(import_result.status());
      pending_arrow_batch_ = import_result.ValueUnsafe();
      pending_row_idx_ = 0;
    }
  }
  return Status::OK();
}

Status PaimonIndexBootstrapScanNode::GetNext(
    RuntimeState* state, RowBatch* row_batch, bool* eos) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedGetNextEventAdder ea(this, eos);
  RETURN_IF_ERROR(ExecDebugAction(TExecNodePhase::GETNEXT, state));

  if (ReachedLimit()) {
    *eos = true;
    return Status::OK();
  }

  *eos = false;
  const int num_rows_before = row_batch->num_rows();
  int added = 0;
  RETURN_IF_ERROR(FillBatch(state, row_batch, &added));
  if (added > 0) row_batch->CommitRows(added);

  if (limit_ != -1) {
    const int64_t produced = row_batch->num_rows() - num_rows_before;
    const int64_t room = limit_ - rows_returned();
    if (produced >= room) {
      if (produced > room) {
        row_batch->set_num_rows(num_rows_before + static_cast<int>(room));
      }
      *eos = true;
    }
  }

  const int produced = row_batch->num_rows() - num_rows_before;
  IncrementNumRowsReturned(produced);
  COUNTER_ADD(rows_emitted_counter_, produced);
  COUNTER_SET(rows_returned_counter_, rows_returned());
  if (scan_eos_ && pending_arrow_batch_ == nullptr && produced == 0) {
    *eos = true;
  }
  return Status::OK();
}

void PaimonIndexBootstrapScanNode::Close(RuntimeState* state) {
  if (is_closed()) return;
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  if (j_scanner_ != nullptr) {
    JNIEnv* env = JniUtil::GetJNIEnv();
    if (env != nullptr) {
      env->CallVoidMethod(j_scanner_, scanner_jni_close_);
      env->DeleteGlobalRef(j_scanner_);
      j_scanner_ = nullptr;
    }
  }
  pending_arrow_batch_.reset();
  ExecNode::Close(state);
}

} // namespace impala
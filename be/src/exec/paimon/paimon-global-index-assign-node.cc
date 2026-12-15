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

#include <arrow/api.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>

#include "exec/arrow-converter.h"
#include "exec/exec-node-util.h"
#include "exec/paimon/paimon-row-batch-converter.h"
#include "exprs/scalar-expr-evaluator.h"
#include "exprs/scalar-expr.h"
#include "exprs/slot-ref.h"
#include "runtime/fragment-state.h"
#include "gen-cpp/PlanNodes_types.h"
#include "runtime/descriptors.h"
#include "runtime/raw-value.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-state.h"
#include "runtime/tuple-row.h"
#include "runtime/tuple.h"
#include "util/jni-util.h"
#include "util/runtime-profile-counters.h"

#include <boost/algorithm/string.hpp>

#include "common/names.h"

namespace impala {

namespace {

static const char* VALUE_KIND_COLUMN = "_VALUE_KIND";
constexpr int8_t RECORD_KIND_ROW = 0;
constexpr int8_t RECORD_KIND_KEY_PART = 1;

int32_t ReadAssignedBucket(TupleRow* row, const SlotDescriptor* slot) {
  Tuple* tuple = row->GetTuple(0);
  return *tuple->GetIntSlot(slot->tuple_offset());
}

Status FromArrowStatus(const arrow::Status& st) {
  DCHECK(!st.ok());
  return Status("Paimon global index assign node: " + st.ToString());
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

Status PaimonGlobalIndexAssignPlanNode::Init(
    const TPlanNode& tnode, FragmentState* state) {
  DCHECK(tnode.__isset.paimon_global_index_assign_node);
  const TPaimonGlobalIndexAssignNode& assign_node =
      tnode.paimon_global_index_assign_node;
  record_kind_slot_id_ = assign_node.record_kind_slot_id;
  if (assign_node.__isset.assigned_bucket_slot_id) {
    assigned_bucket_slot_id_ = assign_node.assigned_bucket_slot_id;
  }
  if (assign_node.__isset.value_kind_slot_id) {
    value_kind_slot_id_ = assign_node.value_kind_slot_id;
  }
  if (assign_node.__isset.data_column_slot_ids) {
    data_column_slot_ids_ = assign_node.data_column_slot_ids;
  }
  if (assign_node.__isset.data_column_names) {
    data_column_names_ = assign_node.data_column_names;
  }
  if (assign_node.__isset.num_assigners) {
    num_assigners_ = assign_node.num_assigners;
  }
  if (assign_node.__isset.cross_partition_statement_mode) {
    cross_partition_statement_mode_ = assign_node.cross_partition_statement_mode;
  }
  if (assign_node.__isset.static_overwrite_partition_json) {
    static_overwrite_partition_json_ = assign_node.static_overwrite_partition_json;
  }
  jni_tbl_obj_.assign(assign_node.jni_tbl_obj.begin(), assign_node.jni_tbl_obj.end());
  RETURN_IF_ERROR(PlanNode::Init(tnode, state));
  if (data_column_slot_ids_.empty()) {
    return Status("Paimon global index assign node missing data column slot ids");
  }
  if (jni_tbl_obj_.empty()) {
    return Status("Paimon global index assign node missing jni_tbl_obj");
  }

  if (data_column_names_.size() != data_column_slot_ids_.size()) {
    return Status(Substitute(
        "Paimon global index assign node: expected $0 data column names, got $1",
        data_column_slot_ids_.size(), data_column_names_.size()));
  }
  for (int col_idx = 0; col_idx < static_cast<int>(data_column_slot_ids_.size());
       ++col_idx) {
    TSlotId sid = data_column_slot_ids_[col_idx];
    const SlotDescriptor* slot = state->desc_tbl().GetSlotDescriptor(SlotId(sid));
    if (slot == nullptr) {
      return Status(Substitute("Invalid data column slot id $0", sid));
    }
    if (slot->col_path().size() > 1) {
      return Status(
          Substitute("Paimon assign node supports only top-level columns: slot $0",
              sid));
    }
    SlotRef* slot_ref = state->obj_pool()->Add(SlotRef::TypeSafeCreate(slot));
    RETURN_IF_ERROR(slot_ref->Init(*row_descriptor_, true, state));
    data_column_exprs_.push_back(slot_ref);

    PaimonRowBatchConverter::Field field;
    field.expr_idx = static_cast<int>(data_column_exprs_.size()) - 1;
    if (!data_column_names_[col_idx].empty()) {
      field.name = data_column_names_[col_idx];
    } else if (slot->col_path().size() == 1) {
      field.name = slot->parent()->table_desc()->GetColumnDesc(slot).name();
    } else {
      return Status(Substitute(
          "Paimon assign node missing column name for slot $0 (empty col_path)", sid));
    }
    field.type = slot->type();
    if (slot->type().IsTimestampType()) {
      // Planner does not pass timestamp precision in slot metadata; use microseconds.
      field.timestamp_precision = 6;
      field.is_timestamp_ltz = false;
    }
    data_column_fields_.push_back(std::move(field));
  }
  return Status::OK();
}

void PaimonGlobalIndexAssignPlanNode::Close() {
  ScalarExpr::Close(data_column_exprs_);
  data_column_exprs_.clear();
  data_column_fields_.clear();
  PlanNode::Close();
}

Status PaimonGlobalIndexAssignPlanNode::CreateExecNode(
    RuntimeState* state, ExecNode** node) const {
  ObjectPool* pool = state->obj_pool();
  *node = pool->Add(new PaimonGlobalIndexAssignNode(pool, *this, state->desc_tbl()));
  return Status::OK();
}

Status PaimonGlobalIndexAssignNode::InitJNI() {
  JNIEnv* env = JniUtil::GetJNIEnv();
  if (env == nullptr) return Status("Failed to get/create JVM");
  RETURN_IF_ERROR(JniUtil::GetGlobalClassRef(env,
      "org/apache/impala/util/paimon/PaimonGlobalIndexAssignerJni", &assigner_jni_cl_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, assigner_jni_cl_, "<init>", "([BI)V",
      &assigner_jni_ctor_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, assigner_jni_cl_, "open",
      "(IIILjava/lang/String;)V", &assigner_jni_open_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, assigner_jni_cl_, "ingestBatch",
      "(JJ[B[I)V", &assigner_jni_ingest_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, assigner_jni_cl_, "finishIngest", "()V",
      &assigner_jni_finish_ingest_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, assigner_jni_cl_, "drainOutputBatch",
      "([J[II)I", &assigner_jni_drain_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(
      env, assigner_jni_cl_, "close", "()V", &assigner_jni_close_));
  return Status::OK();
}

PaimonGlobalIndexAssignNode::PaimonGlobalIndexAssignNode(ObjectPool* pool,
    const PaimonGlobalIndexAssignPlanNode& pnode, const DescriptorTbl& descs)
    : ExecNode(pool, pnode, descs) {}

Status PaimonGlobalIndexAssignNode::Prepare(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  RETURN_IF_ERROR(ExecNode::Prepare(state));

  const auto& pnode = static_cast<const PaimonGlobalIndexAssignPlanNode&>(plan_node_);
  num_assigners_ = std::max(1, pnode.num_assigners_);
  DCHECK_EQ(1, row_desc()->tuple_descriptors().size());
  const TupleDescriptor* tuple_desc = row_desc()->tuple_descriptors()[0];
  for (SlotDescriptor* slot : tuple_desc->slots()) {
    if (slot->id() == pnode.record_kind_slot_id_) record_kind_slot_ = slot;
    if (pnode.assigned_bucket_slot_id_ != TSlotId(-1)
        && slot->id() == pnode.assigned_bucket_slot_id_) {
      assigned_bucket_slot_ = slot;
    }
    if (pnode.value_kind_slot_id_ != TSlotId(-1)
        && slot->id() == pnode.value_kind_slot_id_) {
      value_kind_slot_ = slot;
    }
  }
  if (record_kind_slot_ == nullptr) {
    return Status("Paimon global index assign node missing record-kind slot");
  }
  if (assigned_bucket_slot_ == nullptr) {
    return Status("Paimon global index assign node missing assigned-bucket slot");
  }
  if (value_kind_slot_ == nullptr) {
    return Status("Paimon global index assign node missing value-kind slot");
  }
  DCHECK(!pnode.data_column_exprs_.empty());
  DCHECK_EQ(pnode.data_column_exprs_.size(), pnode.data_column_fields_.size());

  vector<PaimonRowBatchConverter::Field> fields = pnode.data_column_fields_;
  input_expr_evals_.reserve(pnode.data_column_exprs_.size());
  input_field_idxs_.reserve(pnode.data_column_exprs_.size());
  for (int i = 0; i < static_cast<int>(pnode.data_column_exprs_.size()); ++i) {
    ScalarExprEvaluator* eval = nullptr;
    RETURN_IF_ERROR(ScalarExprEvaluator::Create(*pnode.data_column_exprs_[i], state,
        pool_, expr_perm_pool(), expr_results_pool(), &eval));
    fields[i].expr_idx = static_cast<int>(input_expr_evals_.size());
    input_expr_evals_.push_back(eval);
    input_field_idxs_.push_back(i);
  }
  input_converter_.reset(
      new PaimonRowBatchConverter(std::move(fields), state->local_time_zone()));
  RETURN_IF_ERROR(input_converter_->Init());

  RETURN_IF_ERROR(BuildArrowDataSlotIndices(tuple_desc, pnode.data_column_slot_ids_,
      &arrow_data_slot_indices_));
  arrow_converter_.reset(
      new ArrowToTupleConverter(tuple_desc, arrow_data_slot_indices_));
  RETURN_IF_ERROR(arrow_converter_->Init(state));

  ingest_timer_ = ADD_TIMER(runtime_profile_, "AssignIngestTime");
  assign_timer_ = ADD_TIMER(runtime_profile_, "AssignFinishTime");
  output_timer_ = ADD_TIMER(runtime_profile_, "AssignOutputTime");
  rows_emitted_counter_ = ADD_COUNTER(runtime_profile_, "RowsEmitted", TUnit::UNIT);
  return Status::OK();
}

Status PaimonGlobalIndexAssignNode::Open(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedOpenEventAdder ea(this);
  RETURN_IF_ERROR(ExecNode::Open(state));
  RETURN_IF_ERROR(ScalarExprEvaluator::Open(input_expr_evals_, state));
  child_row_batch_.reset(
      new RowBatch(child(0)->row_desc(), state->batch_size(), mem_tracker()));
  RETURN_IF_ERROR(child(0)->Open(state));

  const auto& pnode = static_cast<const PaimonGlobalIndexAssignPlanNode&>(plan_node_);
  JNIEnv* env = JniUtil::GetJNIEnv();
  jbyteArray jtbl = env->NewByteArray(pnode.jni_tbl_obj_.size());
  RETURN_ERROR_IF_EXC(env);
  env->SetByteArrayRegion(jtbl, 0, pnode.jni_tbl_obj_.size(),
      reinterpret_cast<const jbyte*>(pnode.jni_tbl_obj_.data()));
  RETURN_ERROR_IF_EXC(env);
  jobject assigner = env->NewObject(assigner_jni_cl_, assigner_jni_ctor_, jtbl,
      static_cast<jint>(state->batch_size()));
  env->DeleteLocalRef(jtbl);
  RETURN_ERROR_IF_EXC(env);
  RETURN_IF_ERROR(JniUtil::LocalToGlobalRef(env, assigner, &j_assigner_));
  env->DeleteLocalRef(assigner);

  const int assign_id = state->instance_ctx().per_fragment_instance_idx % num_assigners_;
  jstring j_static_json = nullptr;
  if (!pnode.static_overwrite_partition_json_.empty()) {
    j_static_json = env->NewStringUTF(pnode.static_overwrite_partition_json_.c_str());
    RETURN_ERROR_IF_EXC(env);
  }
  env->CallVoidMethod(j_assigner_, assigner_jni_open_, num_assigners_, assign_id,
      static_cast<jint>(pnode.cross_partition_statement_mode_), j_static_json);
  if (j_static_json != nullptr) env->DeleteLocalRef(j_static_json);
  RETURN_ERROR_IF_EXC(env);
  return Status::OK();
}

int8_t PaimonGlobalIndexAssignNode::RecordKind(TupleRow* row) const {
  Tuple* tuple = row->GetTuple(0);
  return *reinterpret_cast<int8_t*>(
      tuple->GetSlot(record_kind_slot_->tuple_offset()));
}

Status PaimonGlobalIndexAssignNode::IngestChildBatch(RowBatch* batch) {
  if (batch->num_rows() == 0) return Status::OK();
  SCOPED_TIMER(ingest_timer_);
  vector<TupleRow*> rows;
  rows.reserve(batch->num_rows());
  vector<int8_t> kinds;
  kinds.reserve(batch->num_rows());
  vector<jint> key_part_buckets;
  key_part_buckets.reserve(batch->num_rows());
  for (int i = 0; i < batch->num_rows(); ++i) {
    TupleRow* row = batch->GetRow(i);
    rows.push_back(row);
    const int8_t kind = RecordKind(row);
    kinds.push_back(kind);
    key_part_buckets.push_back(kind == RECORD_KIND_KEY_PART
        ? ReadAssignedBucket(row, assigned_bucket_slot_) : 0);
  }

  std::shared_ptr<arrow::Array> data;
  RETURN_IF_ERROR(input_converter_->Convert(input_expr_evals_, rows, input_field_idxs_,
      arrow::default_memory_pool(), &data));
  ArrowArray c_array;
  ArrowSchema c_schema;
  arrow::Status st = arrow::ExportArray(*data, &c_array, &c_schema);
  if (!st.ok()) return FromArrowStatus(st);

  JNIEnv* env = JniUtil::GetJNIEnv();
  jbyteArray jkinds = env->NewByteArray(static_cast<jsize>(kinds.size()));
  RETURN_ERROR_IF_EXC(env);
  env->SetByteArrayRegion(jkinds, 0, kinds.size(),
      reinterpret_cast<const jbyte*>(kinds.data()));
  RETURN_ERROR_IF_EXC(env);
  jintArray jkey_buckets = env->NewIntArray(static_cast<jsize>(key_part_buckets.size()));
  RETURN_ERROR_IF_EXC(env);
  env->SetIntArrayRegion(jkey_buckets, 0, key_part_buckets.size(), key_part_buckets.data());
  RETURN_ERROR_IF_EXC(env);
  env->CallVoidMethod(j_assigner_, assigner_jni_ingest_,
      reinterpret_cast<jlong>(&c_schema), reinterpret_cast<jlong>(&c_array), jkinds,
      jkey_buckets);
  env->DeleteLocalRef(jkey_buckets);
  env->DeleteLocalRef(jkinds);
  // Java import releases the C Data Interface structures.
  RETURN_ERROR_IF_EXC(env);
  return Status::OK();
}

Status PaimonGlobalIndexAssignNode::FillOutputBatch(
    RuntimeState* state, RowBatch* row_batch, int* added) {
  *added = 0;
  if (output_eos_ && pending_arrow_batch_ == nullptr) return Status::OK();

  const int capacity = row_batch->capacity() - row_batch->num_rows();
  if (capacity == 0) return Status::OK();

  while (*added < capacity) {
    if (pending_arrow_batch_ != nullptr) {
      const int pending_rows = pending_arrow_batch_->num_rows() - pending_output_idx_;
      const int to_copy = std::min(capacity - *added, pending_rows);
      DCHECK(pending_value_kind_column_ != nullptr);
      DCHECK_EQ(static_cast<int>(pending_buckets_.size()),
          pending_arrow_batch_->num_rows());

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
          pending_output_idx_, pending_output_idx_ + to_copy, tuple_mem,
          expr_results_pool(), arrow_data_slot_indices_, /*clear_tuples=*/true));

      const auto& kind_array =
          static_cast<const arrow::Int8Array&>(*pending_value_kind_column_);
      for (int i = 0; i < to_copy; ++i) {
        TupleRow* out_row = row_batch->GetRow(row_base + i);
        int8_t kind = kind_array.Value(pending_output_idx_ + i);
        Tuple* tuple = out_row->GetTuple(0);
        RawValue::Write(&kind, tuple, value_kind_slot_, nullptr);
        tuple->SetNotNull(value_kind_slot_->null_indicator_offset());

        const int8_t record_kind = RECORD_KIND_ROW;
        RawValue::Write(&record_kind, tuple, record_kind_slot_, nullptr);
        tuple->SetNotNull(record_kind_slot_->null_indicator_offset());

        const int32_t bucket = pending_buckets_[pending_output_idx_ + i];
        Tuple* bucket_tuple = out_row->GetTuple(0);
        RawValue::Write(&bucket, bucket_tuple, assigned_bucket_slot_, nullptr);
        bucket_tuple->SetNotNull(assigned_bucket_slot_->null_indicator_offset());
      }
      pending_output_idx_ += to_copy;
      *added += to_copy;
      if (pending_output_idx_ >= pending_arrow_batch_->num_rows()) {
        pending_arrow_batch_.reset();
        pending_value_kind_column_.reset();
        pending_buckets_.clear();
        pending_output_idx_ = 0;
      }
      continue;
    }

    if (output_eos_) return Status::OK();

    jlongArray jaddrs = nullptr;
    jintArray jbuckets = nullptr;
    JNIEnv* env = JniUtil::GetJNIEnv();
    {
      SCOPED_TIMER(output_timer_);
      jaddrs = env->NewLongArray(3);
      jbuckets = env->NewIntArray(capacity);
      RETURN_ERROR_IF_EXC(env);
      const int drained = env->CallIntMethod(j_assigner_, assigner_jni_drain_,
          jaddrs, jbuckets, capacity);
      RETURN_ERROR_IF_EXC(env);
      if (drained <= 0) {
        output_eos_ = true;
        env->DeleteLocalRef(jaddrs);
        env->DeleteLocalRef(jbuckets);
        return Status::OK();
      }
      jlong addr_buf[3];
      env->GetLongArrayRegion(jaddrs, 0, 3, addr_buf);
      vector<int32_t> buckets(drained);
      env->GetIntArrayRegion(jbuckets, 0, drained, reinterpret_cast<jint*>(buckets.data()));
      env->DeleteLocalRef(jaddrs);
      env->DeleteLocalRef(jbuckets);
      if (addr_buf[0] == 0 || addr_buf[1] == 0) {
        return Status("Paimon assigner drain returned null Arrow export addresses");
      }

      auto import_result = arrow::ImportRecordBatch(
          reinterpret_cast<struct ArrowArray*>(addr_buf[1]),
          reinterpret_cast<struct ArrowSchema*>(addr_buf[0]));
      if (!import_result.ok()) return FromArrowStatus(import_result.status());
      pending_arrow_batch_ = import_result.ValueUnsafe();
      pending_buckets_ = std::move(buckets);
      pending_output_idx_ = 0;

      if (pending_arrow_batch_->num_columns() == 0
          || !boost::iequals(
              pending_arrow_batch_->column_name(0), VALUE_KIND_COLUMN)) {
        return Status(Substitute(
            "Paimon assigner output missing $0 column", VALUE_KIND_COLUMN));
      }
      pending_value_kind_column_ = pending_arrow_batch_->column(0);
      auto removed = pending_arrow_batch_->RemoveColumn(0);
      if (!removed.ok()) return FromArrowStatus(removed.status());
      pending_arrow_batch_ = removed.ValueUnsafe();
    }
  }
  return Status::OK();
}

Status PaimonGlobalIndexAssignNode::GetNext(
    RuntimeState* state, RowBatch* row_batch, bool* eos) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedGetNextEventAdder ea(this, eos);
  RETURN_IF_ERROR(ExecDebugAction(TExecNodePhase::GETNEXT, state));
  DCHECK(!row_batch->AtCapacity());

  if (ReachedLimit()) {
    *eos = true;
    return Status::OK();
  }

  *eos = false;
  const int num_rows_before = row_batch->num_rows();

  while (!row_batch->AtCapacity()) {
    RETURN_IF_CANCELLED(state);
    RETURN_IF_ERROR(QueryMaintenance(state));

    if (!input_finished_) {
      if (!child_eos_) {
        child_row_batch_->Reset();
        RETURN_IF_ERROR(
            child(0)->GetNext(state, child_row_batch_.get(), &child_eos_));
        RETURN_IF_ERROR(IngestChildBatch(child_row_batch_.get()));
      }
      if (child_eos_) {
        {
          SCOPED_TIMER(assign_timer_);
          JNIEnv* env = JniUtil::GetJNIEnv();
          env->CallVoidMethod(j_assigner_, assigner_jni_finish_ingest_);
          RETURN_ERROR_IF_EXC(env);
        }
        input_finished_ = true;
        bootstrap_finished_ = true;
      }
      if (!input_finished_) {
        // Consumed a child batch without producing assign output yet.
        break;
      }
    }

    int added = 0;
    RETURN_IF_ERROR(FillOutputBatch(state, row_batch, &added));
    if (added > 0) row_batch->CommitRows(added);

    if (output_eos_ && pending_arrow_batch_ == nullptr && added == 0) {
      *eos = true;
      break;
    }
    if (added > 0) break;
    if (output_eos_) {
      *eos = true;
      break;
    }
  }

  const int produced = row_batch->num_rows() - num_rows_before;
  IncrementNumRowsReturned(produced);
  COUNTER_ADD(rows_emitted_counter_, produced);
  COUNTER_SET(rows_returned_counter_, rows_returned());
  if (input_finished_ && output_eos_ && pending_arrow_batch_ == nullptr) {
    *eos = true;
  }
  return Status::OK();
}

void PaimonGlobalIndexAssignNode::Close(RuntimeState* state) {
  if (is_closed()) return;
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  if (j_assigner_ != nullptr) {
    JNIEnv* env = JniUtil::GetJNIEnv();
    if (env != nullptr) {
      env->CallVoidMethod(j_assigner_, assigner_jni_close_);
      env->DeleteGlobalRef(j_assigner_);
      j_assigner_ = nullptr;
    }
  }
  child_row_batch_.reset();
  pending_arrow_batch_.reset();
  child(0)->Close(state);
  ScalarExprEvaluator::Close(input_expr_evals_, state);
  ExecNode::Close(state);
}

} // namespace impala
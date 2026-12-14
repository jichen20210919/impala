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

#include "exec/paimon/paimon-jni-table-sink.h"

#include <arrow/api.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>

#include "exec/paimon/paimon-row-batch-converter.h"
#include "exprs/scalar-expr-evaluator.h"
#include "exprs/scalar-expr.h"
#include "rpc/thrift-util.h"
#include "runtime/dml-exec-state.h"
#include "runtime/mem-tracker.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-state.h"
#include "util/debug-util.h"
#include "util/jni-util.h"
#include "util/runtime-profile-counters.h"

#include "common/names.h"

namespace impala {

namespace {

Status FromArrowStatus(const arrow::Status& st) {
  DCHECK(!st.ok());
  return Status("Paimon JNI writer: Arrow export failed: " + st.ToString());
}

int32_t ReadBeInt(const uint8_t* p) {
  return (static_cast<int32_t>(p[0]) << 24) | (static_cast<int32_t>(p[1]) << 16)
      | (static_cast<int32_t>(p[2]) << 8) | static_cast<int32_t>(p[3]);
}

} // namespace

DataSink* PaimonJniTableSinkConfig::CreateSink(RuntimeState* state) const {
  TDataSinkId sink_id = state->fragment().idx;
  DCHECK(tsink_->__isset.table_sink);
  DCHECK(tsink_->table_sink.__isset.paimon_table_sink);
  DCHECK(tsink_->table_sink.paimon_table_sink.write_type
      == TPaimonWriteType::PAIMON_WRITE_JNI);
  return state->obj_pool()->Add(
      new PaimonJniTableSink(sink_id, *this, tsink_->table_sink, state));
}

Status PaimonJniTableSink::InitJNI() {
  DCHECK(paimon_jni_writer_cl_ == nullptr) << "InitJNI() already called!";
  JNIEnv* env = JniUtil::GetJNIEnv();
  if (env == nullptr) return Status("Failed to get/create JVM");
  RETURN_IF_ERROR(JniUtil::GetGlobalClassRef(
      env, "org/apache/impala/util/paimon/PaimonJniWriter", &paimon_jni_writer_cl_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(
      env, paimon_jni_writer_cl_, "<init>", "([B)V", &paimon_jni_writer_ctor_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, paimon_jni_writer_cl_, "WriteBatch", "(JJ)V",
      &paimon_jni_writer_write_batch_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, paimon_jni_writer_cl_, "WriteBatch", "(JJ[I)V",
      &paimon_jni_writer_write_batch_buckets_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, paimon_jni_writer_cl_, "WriteBatch",
      "(JJ[I[B)V", &paimon_jni_writer_write_batch_buckets_kinds_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, paimon_jni_writer_cl_, "PrepareCommit",
      "()[B", &paimon_jni_writer_prepare_commit_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(
      env, paimon_jni_writer_cl_, "close", "()V", &paimon_jni_writer_close_));
  return Status::OK();
}

PaimonJniTableSink::PaimonJniTableSink(TDataSinkId sink_id,
    const DataSinkConfig& sink_config, const TTableSink& table_sink, RuntimeState* state)
  : DataSink(sink_id, sink_config, "PaimonJniTableSink", state),
    paimon_sink_(table_sink.paimon_table_sink),
    table_name_(table_sink.paimon_table_sink.table_location) {
  DCHECK(table_sink.__isset.paimon_table_sink);
  DCHECK(paimon_sink_.write_type == TPaimonWriteType::PAIMON_WRITE_JNI);
}

PaimonJniTableSink::~PaimonJniTableSink() {}

Status PaimonJniTableSink::Prepare(
    RuntimeState* state, MemTracker* parent_mem_tracker) {
  RETURN_IF_ERROR(DataSink::Prepare(state, parent_mem_tracker));
  SCOPED_TIMER(profile()->total_time_counter());

  total_rows_ = ADD_COUNTER(profile(), "TotalNumRows", TUnit::UNIT);
  convert_timer_ = ADD_TIMER(profile(), "PaimonConvertTime");
  write_timer_ = ADD_TIMER(profile(), "PaimonWriteTime");
  prepare_commit_timer_ = ADD_TIMER(profile(), "PaimonPrepareCommitTime");
  num_commit_messages_ = ADD_COUNTER(profile(), "PaimonCommitMessages", TUnit::UNIT);

  const int num_fields = paimon_sink_.field_names.size();
  if (paimon_sink_.field_to_output_expr.size() != num_fields
      || paimon_sink_.field_timestamp_precision.size() != num_fields
      || paimon_sink_.field_is_timestamp_ltz.size() != num_fields) {
    return Status("Inconsistent Paimon JNI table sink parameters for " + table_name_);
  }
  vector<PaimonRowBatchConverter::Field> fields;
  for (int i = 0; i < num_fields; ++i) {
    PaimonRowBatchConverter::Field field;
    field.name = paimon_sink_.field_names[i];
    field.expr_idx = paimon_sink_.field_to_output_expr[i];
    if (field.expr_idx < 0 || field.expr_idx >= output_exprs_.size()) {
      return Status(Substitute("Invalid output expr index $0 for Paimon field '$1'",
          field.expr_idx, field.name));
    }
    field.type = output_exprs_[field.expr_idx]->type();
    field.timestamp_precision = paimon_sink_.field_timestamp_precision[i];
    field.is_timestamp_ltz = paimon_sink_.field_is_timestamp_ltz[i];
    fields.push_back(std::move(field));
    all_field_idxs_.push_back(i);
  }
  converter_.reset(
      new PaimonRowBatchConverter(std::move(fields), state->local_time_zone()));
  RETURN_IF_ERROR(converter_->Init());

  // Serialize the full thrift sink params for the Java writer ctor.
  ThriftSerializer serializer(false);
  TPaimonTableSink sink_copy = paimon_sink_;
  RETURN_IF_ERROR(serializer.SerializeToString<TPaimonTableSink>(
      &sink_copy, &sink_param_serialized_));
  if (paimon_sink_.__isset.assigned_bucket_output_expr_idx) {
    assigned_bucket_output_expr_idx_ = paimon_sink_.assigned_bucket_output_expr_idx;
  }
  if (paimon_sink_.__isset.value_kind_output_expr_idx) {
    value_kind_output_expr_idx_ = paimon_sink_.value_kind_output_expr_idx;
  }
  return Status::OK();
}

Status PaimonJniTableSink::Open(RuntimeState* state) {
  RETURN_IF_ERROR(DataSink::Open(state));
  SCOPED_TIMER(profile()->total_time_counter());
  JNIEnv* env = JniUtil::GetJNIEnv();
  jbyteArray jbytes = env->NewByteArray(sink_param_serialized_.size());
  RETURN_ERROR_IF_EXC(env);
  env->SetByteArrayRegion(jbytes, 0, sink_param_serialized_.size(),
      reinterpret_cast<const jbyte*>(sink_param_serialized_.data()));
  RETURN_ERROR_IF_EXC(env);
  jobject writer =
      env->NewObject(paimon_jni_writer_cl_, paimon_jni_writer_ctor_, jbytes);
  RETURN_ERROR_IF_EXC(env);
  env->DeleteLocalRef(jbytes);
  RETURN_IF_ERROR(JniUtil::LocalToGlobalRef(env, writer, &j_jni_writer_));
  return Status::OK();
}

Status PaimonJniTableSink::WriteRows(const vector<TupleRow*>& rows) {
  std::shared_ptr<arrow::Array> data;
  {
    SCOPED_TIMER(convert_timer_);
    RETURN_IF_ERROR(converter_->Convert(output_expr_evals_, rows, all_field_idxs_,
        arrow::default_memory_pool(), &data));
  }
  const bool distributed_cross_partition =
      paimon_sink_.__isset.cross_partition_insert_mode
      && paimon_sink_.cross_partition_insert_mode
          == TPaimonCrossPartitionInsertMode::DISTRIBUTED;
  if (value_kind_output_expr_idx_ >= 0 && !distributed_cross_partition) {
    arrow::Int8Builder kind_builder(arrow::default_memory_pool());
    arrow::Status st = kind_builder.Reserve(rows.size());
    if (!st.ok()) return FromArrowStatus(st);
    for (TupleRow* row : rows) {
      void* val = output_expr_evals_[value_kind_output_expr_idx_]->GetValue(row);
      if (val == nullptr) {
        return Status("NULL Paimon row value kind for DISTRIBUTED KEY_DYNAMIC row");
      }
      st = kind_builder.Append(*reinterpret_cast<int8_t*>(val));
      if (!st.ok()) return FromArrowStatus(st);
    }
    std::shared_ptr<arrow::Array> kind_array;
    st = kind_builder.Finish(&kind_array);
    if (!st.ok()) return FromArrowStatus(st);
    const auto* struct_array = static_cast<const arrow::StructArray*>(data.get());
    std::vector<std::shared_ptr<arrow::Field>> fields;
    fields.push_back(arrow::field("_VALUE_KIND", arrow::int8()));
    for (const auto& f : struct_array->type()->fields()) fields.push_back(f);
    std::vector<std::shared_ptr<arrow::Array>> children;
    children.push_back(std::move(kind_array));
    for (int i = 0; i < struct_array->num_fields(); ++i) {
      children.push_back(struct_array->field(i));
    }
    arrow::Result<std::shared_ptr<arrow::Array>> wrapped =
        arrow::StructArray::Make(children, fields);
    if (!wrapped.ok()) return FromArrowStatus(wrapped.status());
    data = wrapped.ValueOrDie();
  }
  ArrowArray c_array;
  ArrowSchema c_schema;
  arrow::Status st = arrow::ExportArray(*data, &c_array, &c_schema);
  if (!st.ok()) return FromArrowStatus(st);

  JNIEnv* env = JniUtil::GetJNIEnv();
  {
    SCOPED_TIMER(write_timer_);
    if (assigned_bucket_output_expr_idx_ >= 0) {
      const int num_rows = static_cast<int>(rows.size());
      jintArray j_buckets = env->NewIntArray(num_rows);
      RETURN_ERROR_IF_EXC(env);
      vector<jint> buckets(num_rows);
      for (int i = 0; i < num_rows; ++i) {
        void* val = output_expr_evals_[assigned_bucket_output_expr_idx_]->GetValue(
            rows[i]);
        if (val == nullptr) {
          return Status("NULL assigned bucket for DISTRIBUTED KEY_DYNAMIC insert row");
        }
        buckets[i] = *reinterpret_cast<int32_t*>(val);
      }
      env->SetIntArrayRegion(j_buckets, 0, num_rows, buckets.data());
      RETURN_ERROR_IF_EXC(env);
      if (distributed_cross_partition && value_kind_output_expr_idx_ >= 0) {
        jbyteArray j_kinds = env->NewByteArray(num_rows);
        RETURN_ERROR_IF_EXC(env);
        vector<jbyte> kinds(num_rows);
        for (int i = 0; i < num_rows; ++i) {
          void* val =
              output_expr_evals_[value_kind_output_expr_idx_]->GetValue(rows[i]);
          if (val == nullptr) {
            return Status(
                "NULL Paimon value kind for DISTRIBUTED KEY_DYNAMIC insert row");
          }
          kinds[i] = static_cast<jbyte>(*reinterpret_cast<int8_t*>(val));
        }
        env->SetByteArrayRegion(j_kinds, 0, num_rows, kinds.data());
        RETURN_ERROR_IF_EXC(env);
        env->CallVoidMethod(j_jni_writer_, paimon_jni_writer_write_batch_buckets_kinds_,
            reinterpret_cast<jlong>(&c_schema), reinterpret_cast<jlong>(&c_array),
            j_buckets, j_kinds);
        env->DeleteLocalRef(j_kinds);
      } else {
        env->CallVoidMethod(j_jni_writer_, paimon_jni_writer_write_batch_buckets_,
            reinterpret_cast<jlong>(&c_schema), reinterpret_cast<jlong>(&c_array),
            j_buckets);
      }
      env->DeleteLocalRef(j_buckets);
    } else {
      env->CallVoidMethod(j_jni_writer_, paimon_jni_writer_write_batch_,
          reinterpret_cast<jlong>(&c_schema), reinterpret_cast<jlong>(&c_array));
    }
  }
  // Java import releases the C Data Interface structures.
  Status status = Status::OK();
  RETURN_ERROR_IF_EXC(env);
  return status;
}

Status PaimonJniTableSink::Send(RuntimeState* state, RowBatch* batch) {
  SCOPED_TIMER(profile()->total_time_counter());
  expr_results_pool_->Clear();
  RETURN_IF_ERROR(state->CheckQueryState());
  if (batch->num_rows() == 0) return Status::OK();
  RETURN_IF_ERROR(DebugAction(state->query_options(), "PAIMON_TABLE_SINK_SEND"));

  vector<TupleRow*> rows;
  rows.reserve(batch->num_rows());
  for (int i = 0; i < batch->num_rows(); ++i) rows.push_back(batch->GetRow(i));
  RETURN_IF_ERROR(WriteRows(rows));
  num_rows_written_ += batch->num_rows();
  COUNTER_ADD(total_rows_, batch->num_rows());
  return Status::OK();
}

Status PaimonJniTableSink::ParsePrepareCommitResult(
    const jbyteArray& jbytes, RuntimeState* state) {
  JNIEnv* env = JniUtil::GetJNIEnv();
  jsize len = env->GetArrayLength(jbytes);
  if (len < 8) return Status("Paimon JNI PrepareCommit returned truncated payload");
  vector<uint8_t> buf(len);
  env->GetByteArrayRegion(jbytes, 0, len, reinterpret_cast<jbyte*>(buf.data()));
  RETURN_ERROR_IF_EXC(env);
  int32_t version = ReadBeInt(buf.data());
  int32_t count = ReadBeInt(buf.data() + 4);
  size_t pos = 8;
  vector<string> serialized;
  serialized.reserve(count);
  for (int32_t i = 0; i < count; ++i) {
    if (pos + 4 > buf.size()) {
      return Status("Paimon JNI PrepareCommit payload truncated at message length");
    }
    int32_t msg_len = ReadBeInt(buf.data() + pos);
    pos += 4;
    if (msg_len < 0 || pos + static_cast<size_t>(msg_len) > buf.size()) {
      return Status("Paimon JNI PrepareCommit payload truncated at message body");
    }
    serialized.emplace_back(
        reinterpret_cast<const char*>(buf.data() + pos), msg_len);
    pos += msg_len;
  }
  COUNTER_SET(num_commit_messages_, static_cast<int64_t>(serialized.size()));
  state->dml_exec_state()->AddPaimonCommitMessages(
      num_rows_written_, std::move(serialized), version);
  return Status::OK();
}

Status PaimonJniTableSink::FlushFinal(RuntimeState* state) {
  SCOPED_TIMER(profile()->total_time_counter());
  DCHECK(j_jni_writer_ != nullptr);
  JNIEnv* env = JniUtil::GetJNIEnv();
  jbyteArray jbytes;
  {
    SCOPED_TIMER(prepare_commit_timer_);
    jbytes = static_cast<jbyteArray>(
        env->CallObjectMethod(j_jni_writer_, paimon_jni_writer_prepare_commit_));
  }
  RETURN_ERROR_IF_EXC(env);
  Status status = ParsePrepareCommitResult(jbytes, state);
  env->DeleteLocalRef(jbytes);
  return status;
}

void PaimonJniTableSink::Close(RuntimeState* state) {
  if (closed_) return;
  SCOPED_TIMER(profile()->total_time_counter());
  if (j_jni_writer_ != nullptr) {
    JNIEnv* env = JniUtil::GetJNIEnv();
    if (env != nullptr) {
      env->CallVoidMethod(j_jni_writer_, paimon_jni_writer_close_);
      // Ignore Java exceptions on close; log if present.
      if (env->ExceptionCheck()) {
        env->ExceptionDescribe();
        env->ExceptionClear();
      }
      env->DeleteGlobalRef(j_jni_writer_);
    }
    j_jni_writer_ = nullptr;
  }
  DataSink::Close(state);
  closed_ = true;
}

} // namespace impala

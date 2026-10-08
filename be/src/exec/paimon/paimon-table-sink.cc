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

#include "exec/paimon/paimon-table-sink.h"

#include <algorithm>
#include <cctype>
#include <unordered_map>

#include <arrow/api.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <paimon/bucket/bucket_id_calculator.h>
#include <paimon/commit_message.h>
#include <paimon/file_store_write.h>
#include <paimon/record_batch.h>
#include <paimon/write_context.h>

#include "exec/paimon/impala-paimon-file-system.h"
#include "exec/paimon/impala-paimon-memory-pool.h"
#include "exec/paimon/paimon-native-util.h"
#include "exec/paimon/paimon-row-batch-converter.h"
#include "exprs/scalar-expr-evaluator.h"
#include "exprs/scalar-expr.h"
#include "exprs/slot-ref.h"
#include "runtime/date-value.h"
#include "runtime/dml-exec-state.h"
#include "runtime/exec-env.h"
#include "runtime/io/disk-io-mgr.h"
#include "runtime/io/request-context.h"
#include "runtime/mem-tracker.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-state.h"
#include "runtime/string-value.inline.h"
#include "runtime/tmp-file-mgr.h"
#include "util/debug-util.h"
#include "util/runtime-profile-counters.h"

#include "common/names.h"

namespace impala {

namespace {

Status FromArrowStatus(const arrow::Status& st) {
  DCHECK(!st.ok());
  return Status("Paimon writer: Arrow export failed: " + st.ToString());
}

/// Mirrors Paimon's StringUtils.isNullOrWhitespaceOnly(), which decides whether a
/// string partition value is written to the default partition.
bool IsWhitespaceOnly(const char* ptr, int len) {
  for (int i = 0; i < len; ++i) {
    if (!std::isspace(static_cast<unsigned char>(ptr[i]))) return false;
  }
  return true;
}

} // namespace

DataSink* PaimonTableSinkConfig::CreateSink(RuntimeState* state) const {
  TDataSinkId sink_id = state->fragment().idx;
  return state->obj_pool()->Add(
      new PaimonTableSink(sink_id, *this, tsink_->table_sink, state));
}

PaimonTableSink::PaimonTableSink(TDataSinkId sink_id, const DataSinkConfig& sink_config,
    const TTableSink& table_sink, RuntimeState* state)
  : DataSink(sink_id, sink_config, "PaimonTableSink", state),
    paimon_sink_(table_sink.paimon_table_sink),
    sink_action_(table_sink.action),
    table_name_(table_sink.paimon_table_sink.table_location) {
  DCHECK(table_sink.__isset.paimon_table_sink);
}

PaimonTableSink::~PaimonTableSink() {}

Status PaimonTableSink::Prepare(RuntimeState* state, MemTracker* parent_mem_tracker) {
  RETURN_IF_ERROR(DataSink::Prepare(state, parent_mem_tracker));
  SCOPED_TIMER(profile()->total_time_counter());

  total_rows_ = ADD_COUNTER(profile(), "TotalNumRows", TUnit::UNIT);
  convert_timer_ = ADD_TIMER(profile(), "PaimonConvertTime");
  write_timer_ = ADD_TIMER(profile(), "PaimonWriteTime");
  prepare_commit_timer_ = ADD_TIMER(profile(), "PaimonPrepareCommitTime");
  num_commit_messages_ = ADD_COUNTER(profile(), "PaimonCommitMessages", TUnit::UNIT);

  const int num_fields = paimon_sink_.field_names.size();
  if (paimon_sink_.field_to_output_expr.size() != num_fields
      || paimon_sink_.field_type_nodes.size() != num_fields) {
    return Status("Inconsistent Paimon table sink parameters for " + table_name_);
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
    const ScalarExpr* expr = output_exprs_[field.expr_idx];
    field.type = expr->type();
    for (const TPaimonTypeNodeInfo& node : paimon_sink_.field_type_nodes[i]) {
      PaimonRowBatchConverter::TypeNodeInfo info;
      info.timestamp_precision = node.timestamp_precision;
      info.is_timestamp_ltz = node.is_timestamp_ltz;
      field.nodes.push_back(info);
    }
    if (field.type.IsComplexType()) {
      if (expr->IsSlotRef()) {
        const SlotRef* slot_ref = static_cast<const SlotRef*>(expr);
        field.slot_desc = slot_ref->GetSlotDescriptor();
        field.tuple_idx = slot_ref->GetTupleIdx();
      } else if (!expr->IsLiteral()) {
        return Status(Substitute("Unsupported expression for complex Paimon field "
            "'$0': $1", field.name, expr->DebugString()));
      }
    }
    fields.push_back(std::move(field));
    all_field_idxs_.push_back(i);
  }
  converter_.reset(new PaimonRowBatchConverter(std::move(fields),
      state->local_time_zone()));
  RETURN_IF_ERROR(converter_->Init());

  for (const string& key : paimon_sink_.partition_keys) {
    auto it = std::find(paimon_sink_.field_names.begin(),
        paimon_sink_.field_names.end(), key);
    if (it == paimon_sink_.field_names.end()) {
      return Status(Substitute("Paimon partition key '$0' not found", key));
    }
    partition_field_idxs_.push_back(it - paimon_sink_.field_names.begin());
  }
  if (paimon_sink_.num_buckets > 0) {
    if (!paimon_sink_.__isset.bucket_key_field_pos
        || paimon_sink_.bucket_key_field_pos.empty()) {
      return Status("Missing bucket keys for fixed bucket Paimon table " + table_name_);
    }
    for (int pos : paimon_sink_.bucket_key_field_pos) {
      if (pos < 0 || pos >= num_fields) {
        return Status(Substitute("Invalid Paimon bucket key position $0", pos));
      }
      bucket_field_idxs_.push_back(pos);
    }
  }

  paimon_mem_tracker_ = state->obj_pool()->Add(
      new MemTracker(-1, "Paimon Writer", mem_tracker_.get()));
  pool_ = std::make_shared<ImpalaPaimonMemoryPool>(paimon_mem_tracker_);
  reader_context_ = ExecEnv::GetInstance()->disk_io_mgr()->RegisterContext();
  file_system_ = std::make_shared<ImpalaPaimonFileSystem>(reader_context_.get(),
      /*cache_options=*/0);
  return Status::OK();
}

Status PaimonTableSink::Open(RuntimeState* state) {
  SCOPED_TIMER(profile()->total_time_counter());
  RETURN_IF_ERROR(DataSink::Open(state));

  paimon::WriteContextBuilder builder(paimon_sink_.table_location,
      PrintId(state->query_id()));
  builder.SetOptions(std::map<string, string>(paimon_sink_.write_options.begin(),
      paimon_sink_.write_options.end()));
  builder.WithFileSystem(file_system_);
  builder.WithMemoryPool(pool_);
  TmpFileMgr* tmp_file_mgr = ExecEnv::GetInstance()->tmp_file_mgr();
  if (tmp_file_mgr->NumActiveTmpDevicesLocal() > 0) {
    builder.WithTempDirectory(tmp_file_mgr->GetTmpDirPath(0));
  }
  std::unique_ptr<paimon::WriteContext> write_context;
  IMPALA_PAIMON_ASSIGN_OR_RETURN(write_context, builder.Finish());
  IMPALA_PAIMON_ASSIGN_OR_RETURN(file_store_write_,
      paimon::FileStoreWrite::Create(std::move(write_context)));
  if (paimon_sink_.num_buckets > 0) {
    IMPALA_PAIMON_ASSIGN_OR_RETURN(bucket_id_calculator_,
        paimon::BucketIdCalculator::Create(
            paimon_sink_.is_pk_table, paimon_sink_.num_buckets, pool_));
  }
  return CheckMemLimit(state);
}

void PaimonTableSink::GetPartition(RowBatch* batch, int row_idx,
    map<string, string>* partition) const {
  partition->clear();
  TupleRow* row = batch->GetRow(row_idx);
  for (int i = 0; i < partition_field_idxs_.size(); ++i) {
    const PaimonRowBatchConverter::Field& field =
        converter_->field(partition_field_idxs_[i]);
    void* value = output_expr_evals_[field.expr_idx]->GetValue(row);
    string str;
    if (value == nullptr) {
      str = paimon_sink_.partition_default_name;
    } else {
      switch (field.type.type) {
        case TYPE_BOOLEAN:
          str = *reinterpret_cast<bool*>(value) ? "true" : "false";
          break;
        case TYPE_TINYINT:
          str = std::to_string(*reinterpret_cast<int8_t*>(value));
          break;
        case TYPE_SMALLINT:
          str = std::to_string(*reinterpret_cast<int16_t*>(value));
          break;
        case TYPE_INT:
          str = std::to_string(*reinterpret_cast<int32_t*>(value));
          break;
        case TYPE_BIGINT:
          str = std::to_string(*reinterpret_cast<int64_t*>(value));
          break;
        case TYPE_STRING:
        case TYPE_VARCHAR: {
          const StringValue* sv = reinterpret_cast<const StringValue*>(value);
          if (IsWhitespaceOnly(sv->Ptr(), sv->Len())) {
            str = paimon_sink_.partition_default_name;
          } else {
            str.assign(sv->Ptr(), sv->Len());
          }
          break;
        }
        case TYPE_CHAR: {
          const char* ptr = reinterpret_cast<const char*>(value);
          if (IsWhitespaceOnly(ptr, field.type.len)) {
            str = paimon_sink_.partition_default_name;
          } else {
            str.assign(ptr, field.type.len);
          }
          break;
        }
        case TYPE_DATE:
          str = reinterpret_cast<const DateValue*>(value)->ToString();
          break;
        default:
          DCHECK(false) << "Unsupported Paimon partition type "
                        << field.type.DebugString();
      }
    }
    (*partition)[paimon_sink_.partition_keys[i]] = std::move(str);
  }
}

Status PaimonTableSink::ComputeBuckets(RowBatch* batch, vector<int32_t>* buckets) {
  DCHECK(bucket_id_calculator_ != nullptr);
  vector<TupleRow*> rows(batch->num_rows());
  for (int i = 0; i < rows.size(); ++i) rows[i] = batch->GetRow(i);
  std::shared_ptr<arrow::Array> keys;
  RETURN_IF_ERROR(converter_->Convert(output_expr_evals_, rows, bucket_field_idxs_,
      arrow::default_memory_pool(), &keys));
  ArrowArray c_array;
  ArrowSchema c_schema;
  arrow::Status st = arrow::ExportArray(*keys, &c_array, &c_schema);
  if (!st.ok()) return FromArrowStatus(st);
  buckets->resize(batch->num_rows());
  paimon::Status paimon_st = bucket_id_calculator_->CalculateBucketIds(
      &c_array, &c_schema, buckets->data());
  if (c_array.release != nullptr) c_array.release(&c_array);
  if (c_schema.release != nullptr) c_schema.release(&c_schema);
  RETURN_IF_PAIMON_ERROR(paimon_st);
  return Status::OK();
}

Status PaimonTableSink::WriteRows(const vector<TupleRow*>& rows,
    const map<string, string>& partition, int32_t bucket) {
  std::shared_ptr<arrow::Array> data;
  {
    SCOPED_TIMER(convert_timer_);
    RETURN_IF_ERROR(converter_->Convert(output_expr_evals_, rows, all_field_idxs_,
        arrow::default_memory_pool(), &data));
  }
  ArrowArray c_array;
  arrow::Status st = arrow::ExportArray(*data, &c_array);
  if (!st.ok()) return FromArrowStatus(st);
  paimon::RecordBatchBuilder builder(&c_array);
  builder.SetPartition(partition);
  if (paimon_sink_.num_buckets > 0) builder.SetBucket(bucket);
  if (sink_action_ == TSinkAction::UPDATE) {
    vector<paimon::RecordBatch::RowKind> row_kinds(
        rows.size(), paimon::RecordBatch::RowKind::UPDATE_AFTER);
    builder.SetRowKinds(row_kinds);
  } else if (sink_action_ == TSinkAction::DELETE) {
    vector<paimon::RecordBatch::RowKind> row_kinds(
        rows.size(), paimon::RecordBatch::RowKind::DELETE);
    builder.SetRowKinds(row_kinds);
  }
  std::unique_ptr<paimon::RecordBatch> record_batch;
  IMPALA_PAIMON_ASSIGN_OR_RETURN(record_batch, builder.Finish());
  SCOPED_TIMER(write_timer_);
  RETURN_IF_PAIMON_ERROR(file_store_write_->Write(std::move(record_batch)));
  return Status::OK();
}

Status PaimonTableSink::Send(RuntimeState* state, RowBatch* batch) {
  SCOPED_TIMER(profile()->total_time_counter());
  expr_results_pool_->Clear();
  RETURN_IF_ERROR(state->CheckQueryState());
  if (batch->num_rows() == 0) return Status::OK();
  RETURN_IF_ERROR(DebugAction(state->query_options(), "PAIMON_TABLE_SINK_SEND"));

  vector<int32_t> buckets;
  if (bucket_id_calculator_ != nullptr) RETURN_IF_ERROR(ComputeBuckets(batch, &buckets));

  struct Group {
    map<string, string> partition;
    int32_t bucket;
    vector<TupleRow*> rows;
  };
  vector<Group> groups;
  std::unordered_map<string, int> group_idx_by_key;
  map<string, string> partition;
  string key;
  for (int i = 0; i < batch->num_rows(); ++i) {
    GetPartition(batch, i, &partition);
    int32_t bucket = buckets.empty() ? 0 : buckets[i];
    key.clear();
    for (const auto& entry : partition) {
      key.append(entry.second);
      key.push_back('\0');
    }
    key.append(reinterpret_cast<const char*>(&bucket), sizeof(bucket));
    auto it = group_idx_by_key.find(key);
    if (it == group_idx_by_key.end()) {
      it = group_idx_by_key.emplace(key, groups.size()).first;
      groups.push_back(Group{partition, bucket, {}});
    }
    groups[it->second].rows.push_back(batch->GetRow(i));
  }
  for (const Group& group : groups) {
    RETURN_IF_ERROR(WriteRows(group.rows, group.partition, group.bucket));
  }
  num_rows_written_ += batch->num_rows();
  COUNTER_ADD(total_rows_, batch->num_rows());
  return CheckMemLimit(state);
}

Status PaimonTableSink::FlushFinal(RuntimeState* state) {
  SCOPED_TIMER(profile()->total_time_counter());
  DCHECK(file_store_write_ != nullptr);
  std::vector<std::shared_ptr<paimon::CommitMessage>> messages;
  {
    SCOPED_TIMER(prepare_commit_timer_);
    IMPALA_PAIMON_ASSIGN_OR_RETURN(messages, file_store_write_->PrepareCommit());
  }
  vector<string> serialized;
  serialized.reserve(messages.size());
  for (const auto& message : messages) {
    string bytes;
    IMPALA_PAIMON_ASSIGN_OR_RETURN(bytes,
        paimon::CommitMessage::Serialize(message, pool_));
    serialized.push_back(std::move(bytes));
  }
  COUNTER_SET(num_commit_messages_, static_cast<int64_t>(serialized.size()));
  state->dml_exec_state()->AddPaimonCommitMessages(num_rows_written_,
      std::move(serialized), paimon::CommitMessage::CurrentVersion());
  return CheckMemLimit(state);
}

Status PaimonTableSink::CheckMemLimit(RuntimeState* state) {
  if (!paimon_mem_tracker_->AnyLimitExceeded(MemLimit::HARD)) return Status::OK();
  return paimon_mem_tracker_->MemLimitExceeded(
      state, "Paimon writer exceeded memory limit for table " + table_name_);
}

void PaimonTableSink::Close(RuntimeState* state) {
  if (closed_) return;
  SCOPED_TIMER(profile()->total_time_counter());
  if (reader_context_ != nullptr) reader_context_->Cancel();
  if (file_store_write_ != nullptr) {
    paimon::Status st = file_store_write_->Close();
    if (!st.ok()) {
      LOG(WARNING) << "Failed to close Paimon writer for " << table_name_ << ": "
                   << st.ToString();
    }
    file_store_write_.reset();
  }
  bucket_id_calculator_.reset();
  file_system_.reset();
  if (reader_context_ != nullptr) {
    ExecEnv::GetInstance()->disk_io_mgr()->UnregisterContext(reader_context_.get());
    reader_context_.reset();
  }
  if (pool_ != nullptr) {
    int64_t remaining = pool_->Detach();
    if (remaining > 0) {
      VLOG_QUERY << "Paimon writer for " << table_name_ << " still had " << remaining
                 << " bytes allocated at close";
    }
    pool_.reset();
  }
  if (paimon_mem_tracker_ != nullptr) {
    paimon_mem_tracker_->Close();
    paimon_mem_tracker_ = nullptr;
  }
  DataSink::Close(state);
  closed_ = true;
}

} // namespace impala

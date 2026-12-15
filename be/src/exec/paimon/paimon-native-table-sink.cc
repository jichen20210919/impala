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

#include "exec/paimon/paimon-native-table-sink.h"

#include <unordered_map>

#include <arrow/api.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/compute/api.h>
#include <paimon/bucket/bucket_id_calculator.h>
#include <paimon/commit_message.h>
#include <paimon/file_store_write.h>
#include <paimon/record_batch.h>
#include <paimon/write_context.h>

#include "exec/paimon/impala-paimon-file-system.h"
#include "exec/paimon/impala-paimon-memory-pool.h"
#include "exec/paimon/paimon-async-read-completer.h"
#include "exec/paimon/paimon-native-util.h"
#include "exec/paimon/paimon-row-batch-converter.h"
#include "exprs/scalar-expr-evaluator.h"
#include "exprs/scalar-expr.h"
#include "gutil/strings/substitute.h"
#include "runtime/dml-exec-state.h"
#include "runtime/exec-env.h"
#include "runtime/io/disk-io-mgr.h"
#include "runtime/io/request-context.h"
#include "runtime/mem-tracker.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-state.h"
#include "runtime/tmp-file-mgr.h"
#include "util/debug-util.h"
#include "util/hdfs-util.h"
#include "util/runtime-profile-counters.h"

#include "common/names.h"

DECLARE_bool(always_use_data_cache);
DECLARE_int32(paimon_native_scan_async_read_threads);
DECLARE_int32(paimon_native_scan_async_read_queue_size);

namespace impala {

namespace {

Status FromArrowStatus(const arrow::Status& st) {
  DCHECK(!st.ok());
  return Status("Paimon native writer: Arrow error: " + st.ToString());
}

/// Takes rows at 'indices' from 'data' into a new array.
Status TakeRows(const std::shared_ptr<arrow::Array>& data,
    const std::vector<int32_t>& indices, std::shared_ptr<arrow::Array>* out) {
  arrow::Int32Builder idx_builder;
  arrow::Status st = idx_builder.AppendValues(indices);
  if (!st.ok()) return FromArrowStatus(st);
  std::shared_ptr<arrow::Array> idx_array;
  st = idx_builder.Finish(&idx_array);
  if (!st.ok()) return FromArrowStatus(st);
  arrow::Result<arrow::Datum> taken =
      arrow::compute::Take(data, idx_array, arrow::compute::TakeOptions::NoBoundsCheck());
  if (!taken.ok()) return FromArrowStatus(taken.status());
  *out = taken->make_array();
  return Status::OK();
}

bool IsPaimonDynamicPartitionOverwrite(const TPaimonTableSink& sink) {
  if (sink.__isset.dynamic_partition_overwrite && sink.dynamic_partition_overwrite) {
    return true;
  }
  auto it = sink.write_options.find("dynamic-partition-overwrite");
  return it != sink.write_options.end() && it->second == "true";
}

} // namespace

DataSink* PaimonNativeTableSinkConfig::CreateSink(RuntimeState* state) const {
  TDataSinkId sink_id = state->fragment().idx;
  DCHECK(tsink_->__isset.table_sink);
  DCHECK(tsink_->table_sink.__isset.paimon_table_sink);
  DCHECK(tsink_->table_sink.paimon_table_sink.write_type
      == TPaimonWriteType::PAIMON_WRITE_NATIVE);
  return state->obj_pool()->Add(
      new PaimonNativeTableSink(sink_id, *this, tsink_->table_sink, state));
}

PaimonNativeTableSink::PaimonNativeTableSink(TDataSinkId sink_id,
    const DataSinkConfig& sink_config, const TTableSink& table_sink, RuntimeState* state)
  : DataSink(sink_id, sink_config, "PaimonNativeTableSink", state),
    paimon_sink_(table_sink.paimon_table_sink),
    table_name_(table_sink.paimon_table_sink.table_location) {
  DCHECK(table_sink.__isset.paimon_table_sink);
  DCHECK(paimon_sink_.write_type == TPaimonWriteType::PAIMON_WRITE_NATIVE);
  if (paimon_sink_.__isset.commit_user) commit_user_ = paimon_sink_.commit_user;
}

PaimonNativeTableSink::~PaimonNativeTableSink() {
  ReleaseResources();
}

int PaimonNativeTableSink::ChooseCacheOptions(
    RuntimeState* state, const string& table_location) {
  if (!state->query_options().disable_data_cache
      && (!IsHdfsPath(table_location.c_str()) || FLAGS_always_use_data_cache)) {
    return io::BufferOpts::USE_DATA_CACHE;
  }
  return io::BufferOpts::NO_CACHING;
}

Status PaimonNativeTableSink::SetupFileSystem(RuntimeState* state) {
  reader_context_ = ExecEnv::GetInstance()->disk_io_mgr()->RegisterContext();
  reader_context_->set_bytes_read_counter(
      ADD_COUNTER(profile(), "BytesRead", TUnit::BYTES));
  reader_context_->set_read_timer(ADD_TIMER(profile(), "TotalRawHdfsReadTime"));
  reader_context_->set_open_file_timer(
      ADD_TIMER(profile(), "TotalRawHdfsOpenFileTime"));

  async_read_completer_.reset(new PaimonAsyncReadCompleter());
  RETURN_IF_ERROR(async_read_completer_->Init(
      FLAGS_paimon_native_scan_async_read_threads,
      FLAGS_paimon_native_scan_async_read_queue_size));

  file_system_ = std::make_shared<ImpalaPaimonFileSystem>(reader_context_.get(),
      ChooseCacheOptions(state, paimon_sink_.table_location),
      async_read_completer_.get());
  return Status::OK();
}

void PaimonNativeTableSink::ReleaseResources() {
  if (reader_context_ != nullptr) reader_context_->Cancel();
  if (writer_ != nullptr) {
    paimon::Status st = writer_->Close();
    if (!st.ok()) {
      LOG(WARNING) << "Paimon native writer close failed for " << table_name_
                   << ": " << st.ToString();
    }
    writer_.reset();
  }
  bucket_calculator_.reset();
  if (async_read_completer_ != nullptr) {
    async_read_completer_->DrainAndShutdown();
  }
  file_system_.reset();
  async_read_completer_.reset();
  if (reader_context_ != nullptr) {
    ExecEnv::GetInstance()->disk_io_mgr()->UnregisterContext(reader_context_.get());
    reader_context_.reset();
  }
  if (memory_pool_ != nullptr) {
    memory_pool_->Detach();
    memory_pool_.reset();
  }
  if (mem_tracker_ != nullptr) {
    mem_tracker_->Close();
    mem_tracker_ = nullptr;
  }
}

Status PaimonNativeTableSink::Prepare(
    RuntimeState* state, MemTracker* parent_mem_tracker) {
  RETURN_IF_ERROR(DataSink::Prepare(state, parent_mem_tracker));
  SCOPED_TIMER(profile()->total_time_counter());

  if (commit_user_.empty()) {
    return Status("Paimon native sink missing commit_user for " + table_name_);
  }

  total_rows_ = ADD_COUNTER(profile(), "TotalNumRows", TUnit::UNIT);
  convert_timer_ = ADD_TIMER(profile(), "PaimonConvertTime");
  write_timer_ = ADD_TIMER(profile(), "PaimonWriteTime");
  prepare_commit_timer_ = ADD_TIMER(profile(), "PaimonPrepareCommitTime");
  num_commit_messages_ = ADD_COUNTER(profile(), "PaimonCommitMessages", TUnit::UNIT);

  const int num_fields = paimon_sink_.field_names.size();
  if (paimon_sink_.field_to_output_expr.size() != num_fields
      || paimon_sink_.field_timestamp_precision.size() != num_fields
      || paimon_sink_.field_is_timestamp_ltz.size() != num_fields) {
    return Status(
        "Inconsistent Paimon native table sink parameters for " + table_name_);
  }
  vector<PaimonRowBatchConverter::Field> fields;
  unordered_map<string, int> name_to_idx;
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
    name_to_idx[field.name] = i;
    fields.push_back(std::move(field));
    all_field_idxs_.push_back(i);
  }
  for (const string& key : paimon_sink_.partition_keys) {
    auto it = name_to_idx.find(key);
    if (it == name_to_idx.end()) {
      return Status(Substitute("Partition key '$0' missing from Paimon sink fields",
          key));
    }
    partition_field_idxs_.push_back(it->second);
  }
  if (paimon_sink_.num_buckets > 0) {
    if (!paimon_sink_.__isset.bucket_key_field_pos
        || paimon_sink_.bucket_key_field_pos.empty()) {
      return Status("Paimon native sink missing bucket_key_field_pos for "
          + table_name_);
    }
    for (int32_t pos : paimon_sink_.bucket_key_field_pos) {
      if (pos < 0 || pos >= num_fields) {
        return Status(Substitute("Invalid bucket key field position $0", pos));
      }
      bucket_key_field_idxs_.push_back(pos);
    }
  }
  converter_.reset(
      new PaimonRowBatchConverter(std::move(fields), state->local_time_zone()));
  RETURN_IF_ERROR(converter_->Init());

  mem_tracker_ = state->obj_pool()->Add(new MemTracker(
      -1, "PaimonNativeTableSink", parent_mem_tracker));
  memory_pool_ = std::make_shared<ImpalaPaimonMemoryPool>(mem_tracker_);
  RETURN_IF_ERROR(SetupFileSystem(state));
  return Status::OK();
}

Status PaimonNativeTableSink::EnsureSnapshotDir() {
  // Fresh CREATE TABLE leaves only schema/; paimon-cpp ListDir(snapshot) fails with
  // NotExist. Java writers create the directory lazily — mirror that before Open.
  string snapshot_dir = paimon_sink_.table_location;
  if (!snapshot_dir.empty() && snapshot_dir.back() != '/') snapshot_dir.push_back('/');
  snapshot_dir.append("snapshot");
  bool exists = false;
  IMPALA_PAIMON_ASSIGN_OR_RETURN(exists, file_system_->Exists(snapshot_dir));
  if (!exists) RETURN_IF_PAIMON_ERROR(file_system_->Mkdirs(snapshot_dir));
  return Status::OK();
}

Status PaimonNativeTableSink::Open(RuntimeState* state) {
  RETURN_IF_ERROR(DataSink::Open(state));
  SCOPED_TIMER(profile()->total_time_counter());

  RETURN_IF_ERROR(EnsureSnapshotDir());

  paimon::WriteContextBuilder builder(
      paimon_sink_.table_location, commit_user_);
  builder.WithFileSystem(file_system_);
  builder.WithMemoryPool(memory_pool_);
  if (!paimon_sink_.write_options.empty()) {
    builder.SetOptions(paimon_sink_.write_options);
  }
  const bool dynamic_partition_overwrite = IsPaimonDynamicPartitionOverwrite(paimon_sink_);
  if (paimon_sink_.__isset.is_overwrite && paimon_sink_.is_overwrite
      && !dynamic_partition_overwrite) {
    builder.WithIgnorePreviousFiles(true);
  }
  TmpFileMgr* tmp_mgr = ExecEnv::GetInstance()->tmp_file_mgr();
  if (tmp_mgr != nullptr && tmp_mgr->NumActiveTmpDevices() > 0) {
    vector<TmpFileMgr::DeviceId> devices = tmp_mgr->ActiveTmpDevices();
    if (!devices.empty()) {
      builder.WithTempDirectory(tmp_mgr->GetTmpDirPath(devices[0]));
    }
  }
  std::unique_ptr<paimon::WriteContext> write_context;
  IMPALA_PAIMON_ASSIGN_OR_RETURN(write_context, builder.Finish());
  IMPALA_PAIMON_ASSIGN_OR_RETURN(
      writer_, paimon::FileStoreWrite::Create(std::move(write_context)));

  if (paimon_sink_.num_buckets > 0) {
    IMPALA_PAIMON_ASSIGN_OR_RETURN(bucket_calculator_,
        paimon::BucketIdCalculator::Create(paimon_sink_.is_pk_table,
            paimon_sink_.num_buckets, memory_pool_));
  }
  return Status::OK();
}

Status PaimonNativeTableSink::FormatPartitionValue(const arrow::Array& arr,
    int64_t row, const string& default_name, string* out) {
  if (arr.IsNull(row)) {
    *out = default_name;
    return Status::OK();
  }
  arrow::Result<std::shared_ptr<arrow::Scalar>> scalar = arr.GetScalar(row);
  if (!scalar.ok()) return FromArrowStatus(scalar.status());
  switch ((*scalar)->type->id()) {
    case arrow::Type::STRING:
    case arrow::Type::LARGE_STRING:
    case arrow::Type::BINARY:
    case arrow::Type::LARGE_BINARY: {
      auto* s = static_cast<arrow::BaseBinaryScalar*>((*scalar).get());
      *out = s->value->ToString();
      break;
    }
    default:
      // Arrow Scalar::ToString() matches Paimon path formatting for ints/dates/etc.
      *out = (*scalar)->ToString();
      break;
  }
  return Status::OK();
}

Status PaimonNativeTableSink::ExtractPartition(const arrow::StructArray& data,
    int64_t row, map<string, string>* partition) const {
  partition->clear();
  for (int i = 0; i < partition_field_idxs_.size(); ++i) {
    int field_idx = partition_field_idxs_[i];
    const string& key = paimon_sink_.partition_keys[i];
    std::shared_ptr<arrow::Array> child = data.field(field_idx);
    string value;
    RETURN_IF_ERROR(FormatPartitionValue(
        *child, row, paimon_sink_.partition_default_name, &value));
    (*partition)[key] = value;
  }
  return Status::OK();
}

Status PaimonNativeTableSink::CalculateBuckets(const arrow::StructArray& data,
    vector<int32_t>* bucket_ids) const {
  DCHECK(bucket_calculator_ != nullptr);
  DCHECK(!bucket_key_field_idxs_.empty());
  vector<std::shared_ptr<arrow::Array>> children;
  vector<std::shared_ptr<arrow::Field>> fields;
  children.reserve(bucket_key_field_idxs_.size());
  fields.reserve(bucket_key_field_idxs_.size());
  for (int idx : bucket_key_field_idxs_) {
    children.push_back(data.field(idx));
    fields.push_back(
        arrow::field(paimon_sink_.field_names[idx], children.back()->type()));
  }
  arrow::Result<std::shared_ptr<arrow::StructArray>> bucket_struct =
      arrow::StructArray::Make(children, fields);
  if (!bucket_struct.ok()) return FromArrowStatus(bucket_struct.status());
  ArrowArray c_array;
  ArrowSchema c_schema;
  arrow::Status st = arrow::ExportArray(**bucket_struct, &c_array, &c_schema);
  if (!st.ok()) return FromArrowStatus(st);
  bucket_ids->assign(data.length(), -1);
  paimon::Status calc_st = bucket_calculator_->CalculateBucketIds(
      &c_array, &c_schema, bucket_ids->data());
  // ExportArray transfers ownership; CalculateBucketIds does not free the C structs.
  if (c_array.release) c_array.release(&c_array);
  if (c_schema.release) c_schema.release(&c_schema);
  RETURN_IF_PAIMON_ERROR(calc_st);
  return Status::OK();
}

Status PaimonNativeTableSink::WritePartitionBucket(
    const std::shared_ptr<arrow::Array>& data,
    const map<string, string>& partition, int32_t bucket) {
  ArrowArray c_array;
  arrow::Status st = arrow::ExportArray(*data, &c_array);
  if (!st.ok()) return FromArrowStatus(st);
  paimon::RecordBatchBuilder batch_builder(&c_array);
  batch_builder.SetPartition(partition);
  if (paimon_sink_.num_buckets > 0) {
    batch_builder.SetBucket(bucket);
  }
  std::unique_ptr<paimon::RecordBatch> batch;
  IMPALA_PAIMON_ASSIGN_OR_RETURN(batch, batch_builder.Finish());
  {
    SCOPED_TIMER(write_timer_);
    RETURN_IF_PAIMON_ERROR(writer_->Write(std::move(batch)));
  }
  return Status::OK();
}

Status PaimonNativeTableSink::WriteStructArray(
    const std::shared_ptr<arrow::Array>& data) {
  DCHECK(data->type_id() == arrow::Type::STRUCT);
  auto struct_array = std::static_pointer_cast<arrow::StructArray>(data);
  const int64_t num_rows = struct_array->length();
  if (num_rows == 0) return Status::OK();

  const bool need_partition = !partition_field_idxs_.empty();
  const bool need_bucket = paimon_sink_.num_buckets > 0;

  // Fast path: unpartitioned, unaware or single-bucket.
  if (!need_partition
      && (!need_bucket || paimon_sink_.num_buckets == 1)) {
    map<string, string> empty_partition;
    int32_t bucket = need_bucket ? 0 : -1;
    return WritePartitionBucket(data, empty_partition, bucket);
  }

  vector<int32_t> bucket_ids;
  if (need_bucket) {
    RETURN_IF_ERROR(CalculateBuckets(*struct_array, &bucket_ids));
  }

  // Group rows by (partition, bucket).
  map<pair<string, int32_t>, vector<int32_t>> groups;
  for (int64_t i = 0; i < num_rows; ++i) {
    map<string, string> partition;
    if (need_partition) {
      RETURN_IF_ERROR(ExtractPartition(*struct_array, i, &partition));
    }
    int32_t bucket = need_bucket ? bucket_ids[i] : 0;
    // Encode partition as a stable key for grouping.
    string part_key;
    for (const string& key : paimon_sink_.partition_keys) {
      part_key.append(key);
      part_key.push_back('=');
      part_key.append(partition[key]);
      part_key.push_back('/');
    }
    groups[{part_key, bucket}].push_back(static_cast<int32_t>(i));
  }

  for (const auto& entry : groups) {
    map<string, string> partition;
    if (need_partition) {
      RETURN_IF_ERROR(
          ExtractPartition(*struct_array, entry.second.front(), &partition));
    }
    std::shared_ptr<arrow::Array> sliced;
    RETURN_IF_ERROR(TakeRows(data, entry.second, &sliced));
    RETURN_IF_ERROR(WritePartitionBucket(sliced, partition, entry.first.second));
  }
  return Status::OK();
}

Status PaimonNativeTableSink::WriteRows(
    RuntimeState* state, const vector<TupleRow*>& rows) {
  std::shared_ptr<arrow::Array> data;
  {
    SCOPED_TIMER(convert_timer_);
    RETURN_IF_ERROR(converter_->Convert(output_expr_evals_, rows, all_field_idxs_,
        arrow::default_memory_pool(), &data));
  }
  RETURN_IF_ERROR(WriteStructArray(data));
  if (mem_tracker_->AnyLimitExceeded(MemLimit::HARD)) {
    return mem_tracker_->MemLimitExceeded(
        state, "Paimon native writer exceeded memory limit for " + table_name_);
  }
  return Status::OK();
}

Status PaimonNativeTableSink::Send(RuntimeState* state, RowBatch* batch) {
  SCOPED_TIMER(profile()->total_time_counter());
  expr_results_pool_->Clear();
  RETURN_IF_ERROR(state->CheckQueryState());
  if (batch->num_rows() == 0) return Status::OK();
  RETURN_IF_ERROR(DebugAction(state->query_options(), "PAIMON_TABLE_SINK_SEND"));

  vector<TupleRow*> rows;
  rows.reserve(batch->num_rows());
  for (int i = 0; i < batch->num_rows(); ++i) rows.push_back(batch->GetRow(i));
  RETURN_IF_ERROR(WriteRows(state, rows));
  num_rows_written_ += batch->num_rows();
  COUNTER_ADD(total_rows_, batch->num_rows());
  return Status::OK();
}

Status PaimonNativeTableSink::FlushFinal(RuntimeState* state) {
  SCOPED_TIMER(profile()->total_time_counter());
  DCHECK(writer_ != nullptr);
  vector<std::shared_ptr<paimon::CommitMessage>> messages;
  {
    SCOPED_TIMER(prepare_commit_timer_);
    IMPALA_PAIMON_ASSIGN_OR_RETURN(messages, writer_->PrepareCommit());
  }
  vector<string> serialized;
  serialized.reserve(messages.size());
  for (const auto& msg : messages) {
    string bytes;
    IMPALA_PAIMON_ASSIGN_OR_RETURN(
        bytes, paimon::CommitMessage::Serialize(msg, memory_pool_));
    serialized.push_back(std::move(bytes));
  }
  COUNTER_SET(num_commit_messages_, static_cast<int64_t>(serialized.size()));
  state->dml_exec_state()->AddPaimonCommitMessages(
      num_rows_written_, std::move(serialized),
      paimon::CommitMessage::CurrentVersion());
  return Status::OK();
}

void PaimonNativeTableSink::Close(RuntimeState* state) {
  if (closed_) return;
  SCOPED_TIMER(profile()->total_time_counter());
  ReleaseResources();
  DataSink::Close(state);
  closed_ = true;
}

} // namespace impala

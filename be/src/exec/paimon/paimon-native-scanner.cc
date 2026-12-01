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

#include "exec/paimon/paimon-native-scanner.h"

#include <map>
#include <string>
#include <vector>

#include <arrow/c/abi.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <paimon/defs.h>
#include <paimon/reader/count_reader.h>

#include "common/object-pool.h"
#include "common/status.h"
#include "gutil/strings/substitute.h"
#include "exec/paimon/impala-paimon-file-system.h"
#include "exec/paimon/impala-paimon-memory-pool.h"
#include "exec/paimon/paimon-async-read-completer.h"
#include "exec/paimon/paimon-native-util.h"
#include "exec/paimon/paimon-predicate-converter.h"
#include "exec/paimon/paimon-scan-node.h"
#include "gen-cpp/PaimonObjects_types.h"
#include "rpc/thrift-util.h"
#include "runtime/descriptors.h"
#include "runtime/exec-env.h"
#include "runtime/io/disk-io-mgr.h"
#include "runtime/io/request-context.h"
#include "runtime/mem-tracker.h"
#include "runtime/runtime-state.h"
#include "util/gflag-validator-util.h"
#include "util/hdfs-util.h"
#include "util/impalad-metrics.h"
#include "util/metrics.h"
#include "util/runtime-profile-counters.h"

DEFINE_bool(paimon_native_scan_prefetch, true,
    "If true (the default), native Paimon scans prefetch batches from data files on "
    "background threads. Prefetch stays off when the FE pushed a LIMIT or TopN. "
    "The number of threads per scan node is set by "
    "--paimon_native_scan_prefetch_parallelism.");
DEFINE_int32(paimon_native_scan_prefetch_parallelism, 3,
    "Maximum number of data files that a native Paimon scan node prefetches in "
    "parallel when --paimon_native_scan_prefetch is true.");
DEFINE_validator(paimon_native_scan_prefetch_parallelism, ge_one);
DEFINE_int32(paimon_native_scan_row_to_batch_threads, 4,
    "Number of threads a native Paimon scan node uses to convert merged rows to "
    "batches when reading primary key tables. 1 disables multi-threaded conversion.");
DEFINE_validator(paimon_native_scan_row_to_batch_threads, ge_one);
DEFINE_int32(paimon_native_scan_async_read_threads, 4,
    "Number of threads that wait on IoMgr ScanRange::GetNext() to complete "
    "ImpalaPaimonInputStream::ReadAsync() callbacks for a native Paimon scan.");
DEFINE_validator(paimon_native_scan_async_read_threads, ge_one);
DEFINE_int32(paimon_native_scan_async_read_queue_size, 256,
    "Maximum number of outstanding ReadAsync completions queued per native Paimon "
    "scan. Offer() blocks when the queue is full.");
DEFINE_validator(paimon_native_scan_async_read_queue_size, ge_one);

DECLARE_bool(always_use_data_cache);

namespace impala {

PaimonNativeScanner::PaimonNativeScanner(PaimonScanNode& scan_node)
  : PaimonScannerBase(scan_node) {}

PaimonNativeScanner::~PaimonNativeScanner() {
  // The IoMgr context and the MemTracker must be released even if Prepare() failed
  // before Close().
  ReleaseResources();
}

int PaimonNativeScanner::ChooseCacheOptions(
    RuntimeState* state, const std::string& table_location) {
  // Block locations aren't known, so treat HDFS reads as possibly local and only cache
  // them when forced, the same way HdfsScanNodeBase does for local ranges.
  if (!state->query_options().disable_data_cache
      && (!IsHdfsPath(table_location.c_str()) || FLAGS_always_use_data_cache)) {
    return io::BufferOpts::USE_DATA_CACHE;
  }
  return io::BufferOpts::NO_CACHING;
}

Status PaimonNativeScanner::SetupFileSystem(
    RuntimeState* state, const std::string& table_location) {
  reader_context_ = ExecEnv::GetInstance()->disk_io_mgr()->RegisterContext();
  RuntimeProfile* profile = scan_node_.runtime_profile();
  reader_context_->set_bytes_read_counter(scan_node_.bytes_read_counter());
  reader_context_->set_read_timer(ADD_TIMER(profile, "TotalRawHdfsReadTime"));
  reader_context_->set_open_file_timer(ADD_TIMER(profile, "TotalRawHdfsOpenFileTime"));
  reader_context_->set_data_cache_hit_counter(
      ADD_COUNTER(profile, "DataCacheHitCount", TUnit::UNIT));
  reader_context_->set_data_cache_partial_hit_counter(
      ADD_COUNTER(profile, "DataCachePartialHitCount", TUnit::UNIT));
  reader_context_->set_data_cache_miss_counter(
      ADD_COUNTER(profile, "DataCacheMissCount", TUnit::UNIT));
  reader_context_->set_data_cache_hit_bytes_counter(
      ADD_COUNTER(profile, "DataCacheHitBytes", TUnit::BYTES));
  reader_context_->set_data_cache_miss_bytes_counter(
      ADD_COUNTER(profile, "DataCacheMissBytes", TUnit::BYTES));

  async_read_completer_.reset(new PaimonAsyncReadCompleter());
  RETURN_IF_ERROR(async_read_completer_->Init(FLAGS_paimon_native_scan_async_read_threads,
      FLAGS_paimon_native_scan_async_read_queue_size));

  file_system_ = std::make_shared<ImpalaPaimonFileSystem>(reader_context_.get(),
      ChooseCacheOptions(state, table_location), async_read_completer_.get());
  return Status::OK();
}

Status PaimonNativeScanner::CheckMemLimit(RuntimeState* state) {
  if (!mem_tracker_->AnyLimitExceeded(MemLimit::HARD)) return Status::OK();
  return mem_tracker_->MemLimitExceeded(
      state, "Paimon native reader exceeded memory limit for table " + table_name_);
}

Status PaimonNativeScanner::CreateTableRead(RuntimeState* state,
    const TPaimonNativeScanSetting& setting,
    const std::shared_ptr<paimon::Predicate>& predicate) {
  paimon::ReadContextBuilder read_context_builder(setting.table_location);
  read_context_builder.WithFileSystem(file_system_);
  read_context_builder.WithMemoryPool(pool_);
  std::vector<int32_t> read_field_ids = project_field_ids_;
  if (num_table_columns_ == 0 && (read_row_kind_ || !read_field_ids.empty())) {
    // paimon-cpp reads all columns if none is given, so read a single column when only
    // the row kind or row tracking fields are needed. The row tracking fields are
    // computed from the file metadata, so a physical column is read for them too. It
    // is removed from the batches by NormalizeBatch().
    read_field_ids.push_back(PickExtraColumnFieldId());
    has_extra_column_ = true;
  }
  read_context_builder.SetReadFieldIds(read_field_ids);
  if (setting.__isset.table_schema_json && !setting.table_schema_json.empty()) {
    read_context_builder.SetTableSchema(setting.table_schema_json);
  }
  std::map<std::string, std::string> options;
  if (setting.__isset.table_options) options = setting.table_options;
  // Match the size of the batches returned by paimon-cpp to Impala's row batches.
  options[paimon::Options::READ_BATCH_SIZE] = std::to_string(state->batch_size());
  read_context_builder.SetOptions(options);
  if (predicate != nullptr) read_context_builder.SetPredicate(predicate);
  // Prefetch can read past a pushed LIMIT/TopN; turn it off when the FE pushed one.
  const TPaimonScanNode& paimon_scan = scan_node_.scan_node_;
  const bool topn_pushed =
      paimon_scan.__isset.topn_pushed && paimon_scan.topn_pushed;
  const bool enable_prefetch =
      FLAGS_paimon_native_scan_prefetch && pushed_limit_ < 0 && !topn_pushed;
  read_context_builder.EnablePrefetch(enable_prefetch);
  if (enable_prefetch) {
    read_context_builder.SetPrefetchMaxParallelNum(
        FLAGS_paimon_native_scan_prefetch_parallelism);
  }
  read_context_builder.EnableMultiThreadRowToBatch(
      FLAGS_paimon_native_scan_row_to_batch_threads > 1);
  read_context_builder.SetRowToBatchThreadNumber(
      FLAGS_paimon_native_scan_row_to_batch_threads);
  std::unique_ptr<paimon::ReadContext> read_context;
  IMPALA_PAIMON_ASSIGN_OR_RETURN(read_context, read_context_builder.Finish());
  IMPALA_PAIMON_ASSIGN_OR_RETURN(
      table_read_, paimon::TableRead::Create(std::move(read_context)));
  return Status::OK();
}

Status PaimonNativeScanner::Prepare(RuntimeState* state) {
  RETURN_IF_ERROR(PaimonScannerBase::Prepare(state));

  const TPaimonScanNode& scan_node = scan_node_.scan_node_;
  DCHECK(scan_node.paimon_scan_type == TPaimonScanType::PAIMON_SCAN_NATIVE);
  if (scan_node.__isset.pushed_limit) {
    pushed_limit_ = scan_node.pushed_limit;
    rows_returned_ = 0;
  }
  if (!scan_node.__isset.native_scan_setting) {
    return Status("Native scan setting is missing for Paimon table " + table_name_);
  }
  const TPaimonNativeScanSetting& setting = scan_node.native_scan_setting;

  RuntimeProfile* profile = scan_node_.runtime_profile();
  create_reader_timer_ = ADD_TIMER(profile, "PaimonNativeCreateReaderTime");
  read_timer_ = ADD_TIMER(profile, "PaimonNativeReadTime");
  num_splits_counter_ = ADD_COUNTER(profile, "PaimonNativeSplits", TUnit::UNIT);
  num_batches_counter_ = ADD_COUNTER(profile, "PaimonNativeBatchesRead", TUnit::UNIT);
  SCOPED_TIMER(create_reader_timer_);

  mem_tracker_ = state->obj_pool()->Add(
      new MemTracker(-1, "Paimon Native Reader", scan_node_.mem_tracker()));
  pool_ = std::make_shared<ImpalaPaimonMemoryPool>(mem_tracker_);
  RETURN_IF_ERROR(SetupFileSystem(state, setting.table_location));

  RETURN_IF_ERROR(DeserializeSplits(&data_splits_));

  if (scan_node_.optimize_count_star()) {
    // Splits are already partition-pruned. Do not attach a predicate: a data filter
    // would have left residual conjuncts and disabled the optimization, and a
    // predicate here can knock CountReader off the metadata path.
    RETURN_IF_ERROR(CreateCountReader(state, setting, data_splits_));
    return CheckMemLimit(state);
  }

  native_setting_ = setting;
  if (setting.__isset.predicate) {
    // The predicate only reduces the amount of data read, so a malformed tree is
    // not worth failing the scan for.
    Status convert_status = PaimonPredicateConverter::Convert(
        setting.predicate, project_field_names_, &scan_predicate_);
    if (!convert_status.ok()) {
      LOG(WARNING) << "Ignoring pushed predicate for Paimon table " << table_name_
                   << ": " << convert_status.GetDetail();
      scan_predicate_.reset();
    }
  }

  RETURN_IF_ERROR(OpenBatchReader(state));
  return CheckMemLimit(state);
}

Status PaimonNativeScanner::CreateReader(RuntimeState* state,
    const TPaimonNativeScanSetting& setting,
    const std::shared_ptr<paimon::Predicate>& predicate,
    const std::vector<std::shared_ptr<paimon::Split>>& data_splits) {
  RETURN_IF_ERROR(CreateTableRead(state, setting, predicate));
  IMPALA_PAIMON_ASSIGN_OR_RETURN(batch_reader_, table_read_->CreateReader(data_splits));
  return Status::OK();
}

Status PaimonNativeScanner::CreateCountReader(RuntimeState* state,
    const TPaimonNativeScanSetting& setting,
    const std::vector<std::shared_ptr<paimon::Split>>& data_splits) {
  RETURN_IF_ERROR(CreateTableRead(state, setting, nullptr));
  IMPALA_PAIMON_ASSIGN_OR_RETURN(
      count_reader_, table_read_->CreateCountReader(data_splits));
  return Status::OK();
}

Status PaimonNativeScanner::OpenBatchReader(RuntimeState* state) {
  // paimon-cpp may reject a predicate when building the read context or when creating
  // the BatchReader; retry both steps without the predicate.
  Status status = CreateReader(state, native_setting_, scan_predicate_, data_splits_);
  if (!status.ok() && scan_predicate_ != nullptr) {
    LOG(WARNING) << "Paimon rejected pushed predicate for table " << table_name_
                 << ", retrying without it: " << status.GetDetail();
    batch_reader_.reset();
    table_read_.reset();
    scan_predicate_.reset();
    status = CreateReader(state, native_setting_, nullptr, data_splits_);
  }
  return status;
}

Status PaimonNativeScanner::DeserializeSplits(
    std::vector<std::shared_ptr<paimon::Split>>* data_splits) {
  const std::vector<const ScanRangeParamsPB*>& ranges =
      scan_node_.surviving_scan_ranges();
  for (const ScanRangeParamsPB* params : ranges) {
    DCHECK(params->scan_range().has_paimon_split());
    TPaimonSplit t_split;
    Status status = ParsePaimonSplit(params->scan_range().paimon_split(), &t_split);
    if (!status.ok()) {
      return Status(strings::Substitute(
          "Invalid serialized Paimon split for table $0: $1", table_name_,
          status.GetDetail()));
    }
    // Data and indexed splits are read natively. Java-serialized splits are JNI-only.
    if (t_split.__isset.split_kind) {
      if (t_split.split_kind.size() != t_split.data_split.size()) {
        return Status("Invalid serialized Paimon split kinds for table " + table_name_);
      }
      for (TPaimonSplitKind::type kind : t_split.split_kind) {
        if (kind == TPaimonSplitKind::JAVA_SERIALIZED) {
          return Status("Native Paimon scan only supports data and indexed splits, table "
              + table_name_);
        }
      }
    } else if (!t_split.is_data_split) {
      return Status(
          "Native Paimon scan only supports data splits, table " + table_name_);
    }
    for (const std::string& data_split : t_split.data_split) {
      std::shared_ptr<paimon::Split> split;
      IMPALA_PAIMON_ASSIGN_OR_RETURN(split,
          paimon::Split::Deserialize(data_split.data(), data_split.size(), pool_));
      data_splits->push_back(std::move(split));
    }
  }
  COUNTER_SET(num_splits_counter_, static_cast<int64_t>(data_splits->size()));
  return Status::OK();
}

int32_t PaimonNativeScanner::PickExtraColumnFieldId() const {
  const vector<ColumnDescriptor>& col_descs = tuple_desc_->table_desc()->col_descs();
  DCHECK(!col_descs.empty());
  for (const ColumnDescriptor& col_desc : col_descs) {
    const ColumnType& type = col_desc.type();
    if (!type.IsComplexType() && !type.IsVarLenStringType()) return col_desc.field_id();
  }
  return col_descs[0].field_id();
}

void PaimonNativeScanner::TruncateArrowArray(
    struct ArrowArray* array, int64_t length) {
  DCHECK(array != nullptr);
  DCHECK_GE(length, 0);
  DCHECK_LE(length, array->length);
  array->length = length;
  // null_count is unknown after a partial truncate.
  array->null_count = -1;
  for (int64_t i = 0; i < array->n_children; ++i) {
    if (array->children[i] != nullptr) TruncateArrowArray(array->children[i], length);
  }
}

Status PaimonNativeScanner::GetNextBatchDirect(RuntimeState* state,
    struct ArrowArray** array, struct ArrowSchema** schema, long* rows, void* arg) {
  if (pushed_limit_ >= 0 && rows_returned_ >= pushed_limit_) {
    *rows = 0;
    return Status::OK();
  }
  DCHECK(batch_reader_ != nullptr);
  paimon::BatchReader::ReadBatch batch;
  {
    SCOPED_TIMER(read_timer_);
    IMPALA_PAIMON_ASSIGN_OR_RETURN(batch, batch_reader_->NextBatch());
  }
  if (paimon::BatchReader::IsEofBatch(batch)) {
    *rows = 0;
    return Status::OK();
  }
  COUNTER_ADD(num_batches_counter_, 1);
  // Close() releases these if the batch is not imported.
  arrow_array_.reset(batch.first.release());
  arrow_schema_.reset(batch.second.release());
  RETURN_IF_ERROR(CheckMemLimit(state));
  if (pushed_limit_ >= 0) {
    const int64_t remaining = pushed_limit_ - rows_returned_;
    if (arrow_array_->length > remaining) {
      TruncateArrowArray(arrow_array_.get(), remaining);
    }
    rows_returned_ += arrow_array_->length;
  }
  *array = arrow_array_.get();
  *schema = arrow_schema_.get();
  *rows = arrow_array_->length;
  return Status::OK();
}

Status PaimonNativeScanner::CountRows(RuntimeState* state, int64_t* row_count) {
  DCHECK(scan_node_.optimize_count_star());
  DCHECK(count_reader_ != nullptr);
  DCHECK(row_count != nullptr);
  SCOPED_TIMER(read_timer_);
  IMPALA_PAIMON_ASSIGN_OR_RETURN(*row_count, count_reader_->CountRows());
  RETURN_IF_ERROR(CheckMemLimit(state));
  return Status::OK();
}

/// Name of the row kind column that paimon-cpp batch readers prepend to every batch.
static const char* VALUE_KIND_COLUMN = "_VALUE_KIND";

Status PaimonNativeScanner::NormalizeBatch(
    std::shared_ptr<arrow::RecordBatch>* batch) {
  // The scan node already removed the row kind column if it reads the row kind.
  if ((*batch)->num_columns() > 0 && (*batch)->column_name(0) == VALUE_KIND_COLUMN) {
    auto remove_result = (*batch)->RemoveColumn(0);
    if (!remove_result.ok()) return Status(remove_result.status().message());
    *batch = remove_result.ValueUnsafe();
  }
  // Remove the column that was only read because paimon-cpp reads all columns if none
  // is given, see CreateTableRead().
  if (has_extra_column_ && (*batch)->num_columns() > 0) {
    auto remove_result = (*batch)->RemoveColumn((*batch)->num_columns() - 1);
    if (!remove_result.ok()) return Status(remove_result.status().message());
    *batch = remove_result.ValueUnsafe();
  }
  // With no materialized slots (e.g. count(*)) only the row count is used, and
  // paimon-cpp returns all columns for an empty projection. Nested slots share a
  // top-level column, so the batch has one column per distinct top-level column.
  if (!tuple_desc_->slots().empty()
      && (*batch)->num_columns() != project_field_ids_.size()) {
    return Status(strings::Substitute("Paimon batch for table $0 has $1 columns, "
        "expected $2", table_name_, (*batch)->num_columns(),
        project_field_ids_.size()));
  }
  return Status::OK();
}

void PaimonNativeScanner::UpdateIoCounters() {
  DCHECK(reader_context_ != nullptr);
  RuntimeProfile* profile = scan_node_.runtime_profile();
  RuntimeProfile::Counter* bytes_read_local =
      ADD_COUNTER(profile, "BytesReadLocal", TUnit::BYTES);
  RuntimeProfile::Counter* bytes_read_short_circuit =
      ADD_COUNTER(profile, "BytesReadShortCircuit", TUnit::BYTES);
  RuntimeProfile::Counter* bytes_read_dn_cache =
      ADD_COUNTER(profile, "BytesReadDataNodeCache", TUnit::BYTES);
  bytes_read_local->Set(reader_context_->bytes_read_local());
  bytes_read_short_circuit->Set(reader_context_->bytes_read_short_circuit());
  bytes_read_dn_cache->Set(reader_context_->bytes_read_dn_cache());
  ADD_COUNTER(profile, "CachedFileHandlesHitCount", TUnit::UNIT)
      ->Set(reader_context_->cached_file_handles_hit_count());
  ADD_COUNTER(profile, "CachedFileHandlesMissCount", TUnit::UNIT)
      ->Set(reader_context_->cached_file_handles_miss_count());

  ImpaladMetrics::IO_MGR_BYTES_READ->Increment(scan_node_.bytes_read_counter()->value());
  ImpaladMetrics::IO_MGR_LOCAL_BYTES_READ->Increment(bytes_read_local->value());
  ImpaladMetrics::IO_MGR_SHORT_CIRCUIT_BYTES_READ->Increment(
      bytes_read_short_circuit->value());
  ImpaladMetrics::IO_MGR_CACHED_BYTES_READ->Increment(bytes_read_dn_cache->value());
}

void PaimonNativeScanner::UpdateReaderMetrics() {
  DCHECK(batch_reader_ != nullptr);
  std::shared_ptr<paimon::Metrics> metrics = batch_reader_->GetReaderMetrics();
  if (metrics == nullptr) return;
  std::map<std::string, uint64_t> counters = metrics->GetAllCounters();
  if (counters.empty()) return;
  RuntimeProfile* profile = scan_node_.runtime_profile()->CreateChild(
      "Paimon Reader Metrics");
  for (const auto& entry : counters) {
    const std::string& name = entry.first;
    bool is_bytes = name.size() >= 5 && name.compare(name.size() - 5, 5, "bytes") == 0;
    ADD_COUNTER(profile, name, is_bytes ? TUnit::BYTES : TUnit::UNIT)
        ->Set(static_cast<int64_t>(entry.second));
  }
}

void PaimonNativeScanner::Close(RuntimeState* state) { ReleaseResources(); }

void PaimonNativeScanner::ReleaseResources() {
  if (reader_context_ != nullptr) {
    // Unblock any GetNext() waiting in the async completer before tearing down
    // the paimon-cpp reader.
    reader_context_->Cancel();
    UpdateIoCounters();
  }
  // Releases any batch that was not imported by the scan node.
  arrow_array_.reset();
  arrow_schema_.reset();
  if (batch_reader_ != nullptr) {
    UpdateReaderMetrics();
    batch_reader_->Close();
    batch_reader_.reset();
  }
  count_reader_.reset();
  table_read_.reset();
  // Splits were deserialized into 'pool_'; drop them before Detach().
  data_splits_.clear();
  // Stop issuing new ReadAsync work, then drain in-flight GetNext/callback work
  // before destroying streams owned by 'file_system_'.
  if (async_read_completer_ != nullptr) {
    async_read_completer_->DrainAndShutdown();
  }
  file_system_.reset();
  async_read_completer_.reset();
  if (reader_context_ != nullptr) {
    ExecEnv::GetInstance()->disk_io_mgr()->UnregisterContext(reader_context_.get());
    reader_context_.reset();
  }
  if (pool_ != nullptr) {
    // Arrow buffers may still hold a reference to the pool and free into it later.
    int64_t remaining = pool_->Detach();
    if (remaining > 0) {
      VLOG_QUERY << "Paimon native reader for table " << table_name_ << " still had "
                 << remaining << " bytes allocated at close";
    }
    pool_.reset();
  }
  if (mem_tracker_ != nullptr) {
    mem_tracker_->Close();
    mem_tracker_ = nullptr;
  }
}

} // namespace impala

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

#include "common/object-pool.h"
#include "common/status.h"
#include "gutil/strings/substitute.h"
#include "exec/paimon/impala-paimon-file-system.h"
#include "exec/paimon/impala-paimon-memory-pool.h"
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
#include "util/runtime-profile-counters.h"

DEFINE_bool(paimon_native_scan_prefetch, false,
    "If true, native Paimon scans prefetch batches from data files on background "
    "threads. The number of threads per scan node is set by "
    "--paimon_native_scan_prefetch_parallelism.");
DEFINE_int32(paimon_native_scan_prefetch_parallelism, 3,
    "Maximum number of data files that a native Paimon scan node prefetches in "
    "parallel when --paimon_native_scan_prefetch is true.");
DEFINE_validator(paimon_native_scan_prefetch_parallelism, ge_one);
DEFINE_int32(paimon_native_scan_row_to_batch_threads, 4,
    "Number of threads a native Paimon scan node uses to convert merged rows to "
    "batches when reading primary key tables. 1 disables multi-threaded conversion.");
DEFINE_validator(paimon_native_scan_row_to_batch_threads, ge_one);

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
  // Block locations are not propagated for Paimon splits, so reads are issued with
  // expected_local=false. HdfsScanNodeBase enables the data cache for such possibly-remote
  // ranges, so do the same here. Repeated scans of the many small Paimon files can then be
  // served from the data cache instead of re-reading footers/data from the filesystem.
  if (!state->query_options().disable_data_cache) {
    return io::BufferOpts::USE_DATA_CACHE;
  }
  return io::BufferOpts::NO_CACHING;
}

void PaimonNativeScanner::SetupFileSystem(
    RuntimeState* state, const std::string& table_location) {
  reader_context_ = ExecEnv::GetInstance()->disk_io_mgr()->RegisterContext();
  RuntimeProfile* profile = scan_node_.runtime_profile();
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

  file_system_ = std::make_shared<ImpalaPaimonFileSystem>(
      reader_context_.get(), ChooseCacheOptions(state, table_location));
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
  read_context_builder.SetReadFieldIds(project_field_ids_);
  if (setting.__isset.table_schema_json && !setting.table_schema_json.empty()) {
    read_context_builder.SetTableSchema(setting.table_schema_json);
  }
  std::map<std::string, std::string> options;
  if (setting.__isset.table_options) options = setting.table_options;
  // Match the size of the batches returned by paimon-cpp to Impala's row batches.
  options[paimon::Options::READ_BATCH_SIZE] = std::to_string(state->batch_size());
  read_context_builder.SetOptions(options);
  if (predicate != nullptr) read_context_builder.SetPredicate(predicate);
  read_context_builder.EnablePrefetch(FLAGS_paimon_native_scan_prefetch);
  if (FLAGS_paimon_native_scan_prefetch) {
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
  if (!scan_node.__isset.native_scan_setting) {
    return Status("Native scan setting is missing for Paimon table " + table_name_);
  }
  const TPaimonNativeScanSetting& setting = scan_node.native_scan_setting;

  mem_tracker_ = state->obj_pool()->Add(
      new MemTracker(-1, "Paimon Native Reader", scan_node_.mem_tracker()));
  pool_ = std::make_shared<ImpalaPaimonMemoryPool>(mem_tracker_);
  SetupFileSystem(state, setting.table_location);

  std::shared_ptr<paimon::Predicate> predicate;
  if (setting.__isset.predicate) {
    std::vector<std::string> read_field_names;
    read_field_names.reserve(tuple_desc_->slots().size());
    for (const SlotDescriptor* slot_desc : tuple_desc_->slots()) {
      read_field_names.push_back(
          tuple_desc_->table_desc()->GetColumnDesc(slot_desc).name());
    }
    // The predicate only reduces the amount of data read, so a malformed tree is
    // not worth failing the scan for.
    Status convert_status = PaimonPredicateConverter::Convert(
        setting.predicate, read_field_names, &predicate);
    if (!convert_status.ok()) {
      LOG(WARNING) << "Ignoring pushed predicate for Paimon table " << table_name_
                   << ": " << convert_status.GetDetail();
      predicate.reset();
    }
  }

  std::vector<std::shared_ptr<paimon::Split>> data_splits;
  RETURN_IF_ERROR(DeserializeSplits(&data_splits));

  Status status = CreateReader(state, setting, predicate, data_splits);
  if (!status.ok() && predicate != nullptr) {
    // Reading without the predicate is still correct. Conjuncts that were pushed
    // down but not evaluated by paimon-cpp are rechecked by the scan node. Exact
    // partition predicates are not rechecked, but the splits of this scan were
    // already pruned by them during planning.
    LOG(WARNING) << "Paimon rejected pushed predicate " << predicate->ToString()
                 << " for table " << table_name_ << ", retrying without it: "
                 << status.GetDetail();
    batch_reader_.reset();
    table_read_.reset();
    status = CreateReader(state, setting, nullptr, data_splits);
  }
  RETURN_IF_ERROR(status);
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

Status PaimonNativeScanner::DeserializeSplits(
    std::vector<std::shared_ptr<paimon::Split>>* data_splits) {
  for (const ScanRangeParamsPB& params : *scan_node_.scan_range_params_) {
    DCHECK(params.scan_range().has_paimon_split());
    TPaimonSplit t_split;
    Status status = ParsePaimonSplit(params.scan_range().paimon_split(), &t_split);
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
  return Status::OK();
}

Status PaimonNativeScanner::GetNextBatchDirect(RuntimeState* state,
    struct ArrowArray** array, struct ArrowSchema** schema, long* rows, void* arg) {
  DCHECK(batch_reader_ != nullptr);
  paimon::BatchReader::ReadBatch batch;
  IMPALA_PAIMON_ASSIGN_OR_RETURN(batch, batch_reader_->NextBatch());
  if (paimon::BatchReader::IsEofBatch(batch)) {
    *rows = 0;
    return Status::OK();
  }
  // Close() releases these if the batch is not imported.
  arrow_array_.reset(batch.first.release());
  arrow_schema_.reset(batch.second.release());
  RETURN_IF_ERROR(CheckMemLimit(state));
  *array = arrow_array_.get();
  *schema = arrow_schema_.get();
  *rows = arrow_array_->length;
  return Status::OK();
}

/// Name of the row kind column that paimon-cpp batch readers prepend to every batch.
static const char* VALUE_KIND_COLUMN = "_VALUE_KIND";

Status PaimonNativeScanner::NormalizeBatch(
    std::shared_ptr<arrow::RecordBatch>* batch) {
  if ((*batch)->num_columns() > 0 && (*batch)->column_name(0) == VALUE_KIND_COLUMN) {
    auto remove_result = (*batch)->RemoveColumn(0);
    if (!remove_result.ok()) return Status(remove_result.status().message());
    *batch = remove_result.ValueUnsafe();
  }
  // With no materialized slots (e.g. count(*)) only the row count is used, and
  // paimon-cpp returns all columns for an empty projection.
  if (!tuple_desc_->slots().empty()
      && (*batch)->num_columns() != tuple_desc_->slots().size()) {
    return Status(strings::Substitute("Paimon batch for table $0 has $1 columns, "
        "expected $2", table_name_, (*batch)->num_columns(),
        tuple_desc_->slots().size()));
  }
  return Status::OK();
}

void PaimonNativeScanner::Close(RuntimeState* state) { ReleaseResources(); }

void PaimonNativeScanner::ReleaseResources() {
  // Unblock any read in flight before tearing down the paimon-cpp reader.
  if (reader_context_ != nullptr) reader_context_->Cancel();
  // Releases any batch that was not imported by the scan node.
  arrow_array_.reset();
  arrow_schema_.reset();
  if (batch_reader_ != nullptr) {
    batch_reader_->Close();
    batch_reader_.reset();
  }
  table_read_.reset();
  file_system_.reset();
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

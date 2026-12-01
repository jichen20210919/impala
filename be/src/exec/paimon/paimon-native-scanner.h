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

#pragma once

#include <memory>
#include <vector>

#include <arrow/record_batch.h>
#include <paimon/api.h>

#include "exec/paimon/paimon-scanner-base.h"
#include "util/runtime-profile.h"

namespace impala {

class ImpalaPaimonFileSystem;
class ImpalaPaimonMemoryPool;
class MemTracker;
class PaimonAsyncReadCompleter;
class TPaimonNativeScanSetting;

namespace io {
class RequestContext;
}

/// Releases a heap-allocated Arrow C data interface struct, including its contents if
/// they were not moved out by an importer.
template <typename T>
struct ArrowStructDeleter {
  void operator()(T* arrow_struct) const {
    if (arrow_struct->release != nullptr) arrow_struct->release(arrow_struct);
    delete arrow_struct;
  }
};

/// Scanner that reads Paimon data splits natively with paimon-cpp.
/// All splits assigned to the scan node are read by a single paimon::BatchReader,
/// which returns batches through the Arrow C data interface.
class PaimonNativeScanner : public PaimonScannerBase {
 public:
  explicit PaimonNativeScanner(PaimonScanNode& scan_node);
  ~PaimonNativeScanner() override;

  /// Deserializes the splits and creates the paimon-cpp reader.
  Status Prepare(RuntimeState* state) override;

  /// Gets the next arrow batch. The returned structs stay valid until the next call
  /// or Close(). Ownership of their contents is transferred to the caller on import.
  Status GetNextBatchDirect(RuntimeState* state, struct ArrowArray** array,
      struct ArrowSchema** schema, long* rows, void* arg) override;

  /// Returns the row count from CreateCountReader for count(*) optimization.
  Status CountRows(RuntimeState* state, int64_t* row_count) override;

  /// Drops the row kind column that paimon-cpp prepends to every batch and checks that
  /// the batch has one column per materialized slot.
  Status NormalizeBatch(std::shared_ptr<arrow::RecordBatch>* batch) override;

  /// Closes the reader and releases all paimon-cpp objects.
  void Close(RuntimeState* state) override;

 private:
  /// Registers the IoMgr reader context, creates the ReadAsync completion pool, and
  /// creates 'file_system_' on top of them.
  Status SetupFileSystem(RuntimeState* state, const std::string& table_location);

  /// Returns the io::BufferOpts caching flags for reads of a table at 'table_location'.
  static int ChooseCacheOptions(RuntimeState* state, const std::string& table_location);

  /// Deserializes the splits of the scan ranges assigned to the scan node.
  Status DeserializeSplits(std::vector<std::shared_ptr<paimon::Split>>* data_splits);

  /// Releases all resources. Safe to call more than once and after a failed Prepare().
  void ReleaseResources();

  /// Returns the field id of the column read when no table column is projected but the
  /// row kind is needed. Prefers a fixed length scalar column.
  int32_t PickExtraColumnFieldId() const;

  /// Returns a MemLimitExceeded error if 'mem_tracker_' or any of its ancestors is
  /// over its limit. paimon-cpp allocations never fail on the limit, so this must be
  /// called after each call into paimon-cpp that may allocate.
  Status CheckMemLimit(RuntimeState* state);

  /// Builds the read context and creates 'table_read_'. 'predicate' may be null.
  Status CreateTableRead(RuntimeState* state, const TPaimonNativeScanSetting& setting,
      const std::shared_ptr<paimon::Predicate>& predicate);

  /// Creates 'table_read_' and 'batch_reader_' for 'data_splits'. paimon-cpp may
  /// reject a predicate either when the read context is built or when the reader is
  /// created, so both steps live here and can be retried together. 'predicate' may be
  /// null.
  Status CreateReader(RuntimeState* state, const TPaimonNativeScanSetting& setting,
      const std::shared_ptr<paimon::Predicate>& predicate,
      const std::vector<std::shared_ptr<paimon::Split>>& data_splits);

  /// Creates 'table_read_' and 'count_reader_' for count(*) optimization. Does not
  /// attach a predicate; splits are already partition-pruned by the FE.
  Status CreateCountReader(RuntimeState* state, const TPaimonNativeScanSetting& setting,
      const std::vector<std::shared_ptr<paimon::Split>>& data_splits);

  /// Copies the IoMgr read statistics of 'reader_context_' into the profile.
  void UpdateIoCounters();

  /// Copies the paimon-cpp reader metrics of 'batch_reader_' into a child profile.
  void UpdateReaderMetrics();

  /// Opens 'batch_reader_' over 'data_splits_'. Retries without the pushed predicate
  /// if CreateReader rejects it.
  Status OpenBatchReader(RuntimeState* state);

  /// Truncates 'array' (and its children) to 'length' rows from the start. Used when
  /// a pushed LIMIT would be exceeded by the current batch.
  static void TruncateArrowArray(struct ArrowArray* array, int64_t length);

  /// Time spent deserializing splits and creating the paimon-cpp TableRead and
  /// BatchReader (Prepare path).
  RuntimeProfile::Counter* create_reader_timer_ = nullptr;
  /// Time spent in paimon-cpp BatchReader::NextBatch() or CountReader::CountRows().
  RuntimeProfile::Counter* read_timer_ = nullptr;
  RuntimeProfile::Counter* num_splits_counter_ = nullptr;
  RuntimeProfile::Counter* num_batches_counter_ = nullptr;

  /// FE-pushed LIMIT for reader early stop. -1 means unset.
  int32_t pushed_limit_ = -1;
  /// Rows already returned by GetNextBatchDirect when 'pushed_limit_' is set.
  int64_t rows_returned_ = 0;

  /// Tracks all memory allocated by paimon-cpp through 'pool_'. Owned by the
  /// RuntimeState's object pool and closed in ReleaseResources().
  MemTracker* mem_tracker_ = nullptr;
  /// IoMgr context for all reads issued by 'file_system_'. Unregistered in Close().
  std::unique_ptr<io::RequestContext> reader_context_;
  /// Completes ReadAsync GetNext() waits for streams opened by 'file_system_'.
  std::unique_ptr<PaimonAsyncReadCompleter> async_read_completer_;
  std::shared_ptr<ImpalaPaimonFileSystem> file_system_;
  std::shared_ptr<ImpalaPaimonMemoryPool> pool_;
  std::unique_ptr<paimon::TableRead> table_read_;
  std::unique_ptr<paimon::BatchReader> batch_reader_;
  std::unique_ptr<paimon::CountReader> count_reader_;
  std::unique_ptr<ArrowArray, ArrowStructDeleter<ArrowArray>> arrow_array_;
  std::unique_ptr<ArrowSchema, ArrowStructDeleter<ArrowSchema>> arrow_schema_;

  /// Deserialized splits from surviving scan ranges, read by a single BatchReader.
  std::vector<std::shared_ptr<paimon::Split>> data_splits_;
  TPaimonNativeScanSetting native_setting_;
  std::shared_ptr<paimon::Predicate> scan_predicate_;
};

} // namespace impala

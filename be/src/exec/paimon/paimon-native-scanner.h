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

#include <paimon/api.h>

#include "exec/paimon/paimon-scanner-base.h"
#include "util/runtime-profile.h"

namespace impala {

class ImpalaPaimonFileSystem;
class ImpalaPaimonMemoryPool;
class MemTracker;
class TPaimonNativeScanSetting;

namespace io {
class RequestContext;
}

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

  /// Closes the reader and releases all paimon-cpp objects.
  void Close(RuntimeState* state) override;

 private:
  /// Registers the IoMgr reader context and creates 'file_system_' on top of it.
  void SetupFileSystem(RuntimeState* state, const std::string& table_location);

  /// Builds the read context and creates 'table_read_'. 'predicate' may be null.
  Status CreateTableRead(RuntimeState* state, const TPaimonNativeScanSetting& setting,
      const std::shared_ptr<paimon::Predicate>& predicate);

  /// Returns the field id of the column read when no table column is projected but the
  /// row kind is needed. Prefers a fixed length scalar column.
  int32_t PickExtraColumnFieldId() const;

  /// Returns a MemLimitExceeded error if 'mem_tracker_' or any of its ancestors is
  /// over its limit. paimon-cpp allocations never fail on the limit, so this must be
  /// called after each call into paimon-cpp that may allocate.
  Status CheckMemLimit(RuntimeState* state);

  /// Copies the IoMgr read statistics of 'reader_context_' into the profile.
  void UpdateIoCounters();

  /// Copies the paimon-cpp reader metrics of 'batch_reader_' into a child profile.
  void UpdateReaderMetrics();

  /// Time spent deserializing splits and creating the paimon-cpp reader.
  RuntimeProfile::Counter* create_reader_timer_ = nullptr;
  /// Time spent in paimon-cpp BatchReader::NextBatch().
  RuntimeProfile::Counter* read_timer_ = nullptr;
  RuntimeProfile::Counter* num_splits_counter_ = nullptr;
  RuntimeProfile::Counter* num_batches_counter_ = nullptr;

  /// Tracks all memory allocated by paimon-cpp through 'pool_'. Owned by the
  /// RuntimeState's object pool and closed in Close().
  MemTracker* mem_tracker_ = nullptr;
  std::shared_ptr<ImpalaPaimonMemoryPool> pool_;
  /// IoMgr context for all reads issued by 'file_system_'. Unregistered in Close().
  std::unique_ptr<io::RequestContext> reader_context_;
  std::shared_ptr<ImpalaPaimonFileSystem> file_system_;
  std::unique_ptr<paimon::TableRead> table_read_;
  std::unique_ptr<paimon::BatchReader> batch_reader_;
  std::unique_ptr<ArrowArray> arrow_array_;
  std::unique_ptr<ArrowSchema> arrow_schema_;
};

} // namespace impala

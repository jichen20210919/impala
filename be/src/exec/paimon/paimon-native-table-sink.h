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

#include <map>
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "exec/data-sink.h"
#include "gen-cpp/PaimonObjects_types.h"

namespace arrow {
class Array;
class StructArray;
}

namespace paimon {
class BucketIdCalculator;
class FileStoreWrite;
class FileSystem;
}

namespace impala {

class ImpalaPaimonMemoryPool;
class PaimonAsyncReadCompleter;
class PaimonRowBatchConverter;
class TupleRow;

namespace io {
class RequestContext;
}

class PaimonNativeTableSinkConfig : public DataSinkConfig {
 public:
  DataSink* CreateSink(RuntimeState* state) const override;
  ~PaimonNativeTableSinkConfig() override {}
};

/// Sink that writes rows into a Paimon table through paimon-cpp FileStoreWrite.
/// Rows are converted to Arrow, wrapped as RecordBatch, and committed via
/// PrepareCommit(). Serialized CommitMessages (with CurrentVersion()) go to
/// DmlExecState for catalogd Java commit (Impala-WR2).
class PaimonNativeTableSink : public DataSink {
 public:
  PaimonNativeTableSink(TDataSinkId sink_id, const DataSinkConfig& sink_config,
      const TTableSink& table_sink, RuntimeState* state);
  ~PaimonNativeTableSink() override;

  Status Prepare(RuntimeState* state, MemTracker* parent_mem_tracker) override;
  Status Open(RuntimeState* state) override;
  Status Send(RuntimeState* state, RowBatch* batch) override;
  Status FlushFinal(RuntimeState* state) override;
  void Close(RuntimeState* state) override;

 private:
  /// Registers an IoMgr reader context so FileStoreWrite can Open() schema/snapshot
  /// files through ImpalaPaimonFileSystem while still writing via libhdfs.
  Status SetupFileSystem(RuntimeState* state);
  /// Creates table_location/snapshot when missing (empty tables after CREATE).
  Status EnsureSnapshotDir();
  static int ChooseCacheOptions(RuntimeState* state, const std::string& table_location);
  void ReleaseResources();

  Status WriteRows(RuntimeState* state, const std::vector<TupleRow*>& rows);
  Status WriteStructArray(const std::shared_ptr<arrow::Array>& data);
  Status WritePartitionBucket(const std::shared_ptr<arrow::Array>& data,
      const std::map<std::string, std::string>& partition, int32_t bucket);
  Status ExtractPartition(const arrow::StructArray& data, int64_t row,
      std::map<std::string, std::string>* partition) const;
  Status CalculateBuckets(const arrow::StructArray& data,
      std::vector<int32_t>* bucket_ids) const;
  static Status FormatPartitionValue(const arrow::Array& arr, int64_t row,
      const std::string& default_name, std::string* out);

  const TPaimonTableSink paimon_sink_;
  std::string table_name_;
  std::string commit_user_;

  std::unique_ptr<PaimonRowBatchConverter> converter_;
  std::vector<int> all_field_idxs_;
  /// Indexes into the Arrow struct for partition key fields (schema order).
  std::vector<int> partition_field_idxs_;
  /// Indexes into the Arrow struct for bucket key fields.
  std::vector<int> bucket_key_field_idxs_;

  std::unique_ptr<io::RequestContext> reader_context_;
  std::unique_ptr<PaimonAsyncReadCompleter> async_read_completer_;
  std::shared_ptr<paimon::FileSystem> file_system_;
  std::shared_ptr<ImpalaPaimonMemoryPool> memory_pool_;
  std::unique_ptr<paimon::FileStoreWrite> writer_;
  std::unique_ptr<paimon::BucketIdCalculator> bucket_calculator_;

  int64_t num_rows_written_ = 0;
  MemTracker* mem_tracker_ = nullptr;

  RuntimeProfile::Counter* total_rows_ = nullptr;
  RuntimeProfile::Counter* convert_timer_ = nullptr;
  RuntimeProfile::Counter* write_timer_ = nullptr;
  RuntimeProfile::Counter* prepare_commit_timer_ = nullptr;
  RuntimeProfile::Counter* num_commit_messages_ = nullptr;
};

} // namespace impala

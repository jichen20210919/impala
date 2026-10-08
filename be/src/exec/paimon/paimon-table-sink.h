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

namespace paimon {
class BucketIdCalculator;
class FileStoreWrite;
}

namespace impala {

class ImpalaPaimonFileSystem;
class ImpalaPaimonMemoryPool;
class PaimonRowBatchConverter;
class TupleRow;

namespace io {
class RequestContext;
}

class PaimonTableSinkConfig : public DataSinkConfig {
 public:
  DataSink* CreateSink(RuntimeState* state) const override;
  ~PaimonTableSinkConfig() override {}
};

/// Sink that writes rows into a Paimon table with paimon-cpp's FileStoreWrite.
///
/// Rows of each input batch are grouped by Paimon partition and bucket, converted to
/// Arrow and handed to the writer. Data files are written to their final location.
/// In FlushFinal() the writer produces Paimon commit messages that are reported to the
/// coordinator through the DmlExecState. catalogd commits them once all sinks finished,
/// so nothing becomes visible before the whole statement succeeds.
class PaimonTableSink : public DataSink {
 public:
  PaimonTableSink(TDataSinkId sink_id, const DataSinkConfig& sink_config,
      const TTableSink& table_sink, RuntimeState* state);
  ~PaimonTableSink() override;

  Status Prepare(RuntimeState* state, MemTracker* parent_mem_tracker) override;
  Status Open(RuntimeState* state) override;
  Status Send(RuntimeState* state, RowBatch* batch) override;
  Status FlushFinal(RuntimeState* state) override;
  void Close(RuntimeState* state) override;

 private:
  /// Computes the Paimon partition of row 'row_idx' of 'batch' as partition key name to
  /// partition value string, as expected by paimon-cpp.
  void GetPartition(RowBatch* batch, int row_idx,
      std::map<std::string, std::string>* partition) const;

  /// Computes the bucket of each row of 'batch' into 'buckets'.
  Status ComputeBuckets(RowBatch* batch, std::vector<int32_t>* buckets);

  /// Writes 'rows', which all belong to 'partition' and 'bucket', into the Paimon
  /// writer. 'bucket' is ignored for unaware bucket tables.
  Status WriteRows(const std::vector<TupleRow*>& rows,
      const std::map<std::string, std::string>& partition, int32_t bucket);

  Status CheckMemLimit(RuntimeState* state);

  const TPaimonTableSink paimon_sink_;
  const TSinkAction::type sink_action_;
  std::string table_name_;

  std::unique_ptr<PaimonRowBatchConverter> converter_;
  /// Converter field indices of all fields, in Paimon schema order.
  std::vector<int> all_field_idxs_;
  /// Converter field indices of the partition keys, in Paimon partition key order.
  std::vector<int> partition_field_idxs_;
  /// Converter field indices of the bucket keys. Empty for unaware bucket tables.
  std::vector<int> bucket_field_idxs_;

  /// Tracks memory allocated by paimon-cpp. Child of 'mem_tracker_'.
  MemTracker* paimon_mem_tracker_ = nullptr;
  std::shared_ptr<ImpalaPaimonMemoryPool> pool_;
  std::unique_ptr<io::RequestContext> reader_context_;
  std::shared_ptr<ImpalaPaimonFileSystem> file_system_;
  std::unique_ptr<paimon::FileStoreWrite> file_store_write_;
  std::unique_ptr<paimon::BucketIdCalculator> bucket_id_calculator_;

  int64_t num_rows_written_ = 0;

  RuntimeProfile::Counter* total_rows_ = nullptr;
  RuntimeProfile::Counter* convert_timer_ = nullptr;
  RuntimeProfile::Counter* write_timer_ = nullptr;
  RuntimeProfile::Counter* prepare_commit_timer_ = nullptr;
  RuntimeProfile::Counter* num_commit_messages_ = nullptr;
};

} // namespace impala

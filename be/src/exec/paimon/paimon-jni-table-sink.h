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

#include <jni.h>
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "exec/data-sink.h"
#include "gen-cpp/PaimonObjects_types.h"

namespace impala {

class PaimonRowBatchConverter;
class TupleRow;

class PaimonJniTableSinkConfig : public DataSinkConfig {
 public:
  DataSink* CreateSink(RuntimeState* state) const override;
  ~PaimonJniTableSinkConfig() override {}
};

/// Sink that writes rows into a Paimon table through the Java BatchTableWrite via JNI.
/// Rows are converted to Arrow, exported with the C Data Interface, and handed to
/// org.apache.impala.util.paimon.PaimonJniWriter. FlushFinal() returns serialized
/// CommitMessages to DmlExecState for catalogd commit.
class PaimonJniTableSink : public DataSink {
 public:
  PaimonJniTableSink(TDataSinkId sink_id, const DataSinkConfig& sink_config,
      const TTableSink& table_sink, RuntimeState* state);
  ~PaimonJniTableSink() override;

  /// JNI setup. Creates global references for Java classes and finds method ids.
  static Status InitJNI() WARN_UNUSED_RESULT;

  Status Prepare(RuntimeState* state, MemTracker* parent_mem_tracker) override;
  Status Open(RuntimeState* state) override;
  Status Send(RuntimeState* state, RowBatch* batch) override;
  Status FlushFinal(RuntimeState* state) override;
  void Close(RuntimeState* state) override;

 private:
  Status WriteRows(const std::vector<TupleRow*>& rows);
  Status ParsePrepareCommitResult(const jbyteArray& jbytes, RuntimeState* state);

  const TPaimonTableSink paimon_sink_;
  std::string table_name_;
  std::string sink_param_serialized_;

  std::unique_ptr<PaimonRowBatchConverter> converter_;
  std::vector<int> all_field_idxs_;

  int64_t num_rows_written_ = 0;
  int assigned_bucket_output_expr_idx_ = -1;
  int value_kind_output_expr_idx_ = -1;

  RuntimeProfile::Counter* total_rows_ = nullptr;
  RuntimeProfile::Counter* convert_timer_ = nullptr;
  RuntimeProfile::Counter* write_timer_ = nullptr;
  RuntimeProfile::Counter* prepare_commit_timer_ = nullptr;
  RuntimeProfile::Counter* num_commit_messages_ = nullptr;

  inline static jclass paimon_jni_writer_cl_ = nullptr;
  inline static jmethodID paimon_jni_writer_ctor_ = nullptr;
  inline static jmethodID paimon_jni_writer_write_batch_ = nullptr;
  inline static jmethodID paimon_jni_writer_write_batch_buckets_ = nullptr;
  inline static jmethodID paimon_jni_writer_write_batch_buckets_kinds_ = nullptr;
  inline static jmethodID paimon_jni_writer_prepare_commit_ = nullptr;
  inline static jmethodID paimon_jni_writer_close_ = nullptr;

  jobject j_jni_writer_ = nullptr;
};

} // namespace impala

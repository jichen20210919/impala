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
#include <unordered_map>

#include "common/object-pool.h"
#include "exec/exec-node.h"
#include "exec/paimon/paimon-deletion-vector.h"
#include "runtime/row-batch.h"
#include "runtime/string-value.h"

namespace impala {

class RowBatch;
class Tuple;
class TupleRow;

namespace io {
class RequestContext;
}

/// Plan-time state for a single-child Paimon deletion-vector filter.
/// Deleted positions are loaded from FbPaimonSplitMetadata on the child
/// HDFS scan's file metadata. There is no position-delete scan child.
class PaimonDeletePlanNode : public PlanNode {
 public:
  Status Init(const TPlanNode& tnode, FragmentState* state) override;
  Status CreateExecNode(RuntimeState* state, ExecNode** node) const override;

  ~PaimonDeletePlanNode() override {}

  /// When true, output rows null out INPUT__FILE__NAME. The path is only
  /// needed to select a deletion bitmap.
  bool clear_file_path_slot_ = false;
};

/// Drops child rows whose file position is present in that file's Paimon
/// deletion bitmap. Output tuples are the child's tuples. A file with no
/// deletion vector, or an empty bitmap, is passed through. A missing or
/// corrupt vector is an error and is never treated as an empty bitmap.
class PaimonDeleteNode : public ExecNode {
 public:
  PaimonDeleteNode(ObjectPool* pool, const PaimonDeletePlanNode& pnode,
      const DescriptorTbl& descs);
  ~PaimonDeleteNode() override;

  Status Prepare(RuntimeState* state) override;
  Status Open(RuntimeState* state) override;
  Status GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) override;
  Status Reset(RuntimeState* state, RowBatch* row_batch) override;
  void Close(RuntimeState* state) override;

 private:
  using DeleteMap =
      std::unordered_map<StringValue, std::unique_ptr<PaimonDeletionBitmap>>;

  /// Loads deletion vectors for the child HDFS scan ranges assigned to this
  /// fragment instance. Keyed by the data file path written into
  /// INPUT__FILE__NAME.
  Status LoadDeletionVectors(RuntimeState* state) WARN_UNUSED_RESULT;

  /// Copies non-deleted rows from the current child batch into 'out'.
  /// Advances child_row_idx_. Does not CommitRows().
  int FilterChildBatch(RowBatch* out);

  /// Counts a leading run of rows to keep. Advances 'it' past kept rows and
  /// past a deleted row that ends the run. Stops at a file-path change
  /// without consuming that row. 'bitmap' null means every row of 'path' is
  /// kept.
  int CountRowsToCopy(const PaimonDeletionBitmap* bitmap, const StringValue* path,
      int remaining_capacity, RowBatch::Iterator* it);

  const StringValue* PathOf(TupleRow* row) const;
  int64_t PosOf(TupleRow* row) const;
  bool SamePath(const StringValue* a, const StringValue* b) const;

  bool clear_file_path_slot_ = false;
  bool deletion_vectors_loaded_ = false;

  int tuple_idx_ = 0;
  int file_path_offset_ = -1;
  int pos_offset_ = -1;
  NullIndicatorOffset file_path_null_indicator_offset_{0, -1};
  NullIndicatorOffset pos_null_indicator_offset_{0, -1};

  DeleteMap deleted_rows_;
  ObjectPool obj_pool_;
  std::unique_ptr<io::RequestContext> reader_context_;

  std::unique_ptr<RowBatch> child_row_batch_;
  int child_row_idx_ = 0;
  bool child_eos_ = false;

  RuntimeProfile::Counter* dv_load_timer_ = nullptr;
  RuntimeProfile::Counter* deletion_vectors_loaded_counter_ = nullptr;
  RuntimeProfile::Counter* rows_deleted_counter_ = nullptr;
  RuntimeProfile::Counter* data_cache_hit_count_ = nullptr;
  RuntimeProfile::Counter* data_cache_partial_hit_count_ = nullptr;
  RuntimeProfile::Counter* data_cache_miss_count_ = nullptr;
  RuntimeProfile::Counter* data_cache_hit_bytes_ = nullptr;
  RuntimeProfile::Counter* data_cache_miss_bytes_ = nullptr;
};

} // namespace impala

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

#include <deque>
#include <memory>
#include <vector>

#include "exec/hdfs-scan-node-base.h"
#include "exec/paimon/paimon-mor-merger.h"
#include "gen-cpp/PaimonObjects_generated.h"

namespace impala {

class MemPool;
class SlotDescriptor;

/// Plan-time state for Impala-native Paimon MOR. Extends HdfsScanPlanNode so
/// Parquet ordered-run readers can host HdfsParquetScanner (MT GetNext path).
class PaimonMorScanPlanNode : public HdfsScanPlanNode {
 public:
  Status Init(const TPlanNode& tnode, FragmentState* state) override;
  Status CreateExecNode(RuntimeState* state, ExecNode** node) const override;
  /// Skip HdfsColumnarScanner codegen so residual predicates are not baked into
  /// ordered-run ProcessScratchBatch (must evaluate only after merge).
  void Codegen(FragmentState* state) override;
  ~PaimonMorScanPlanNode() override {}
};

/// Native MOR scan: one merge unit per assigned scan range (FbPaimonMergeSplit in
/// file_metadata). Sequential Parquet run readers + DV-before-merge + dedup heap.
class PaimonMorScanNode : public HdfsScanNodeBase {
 public:
  PaimonMorScanNode(ObjectPool* pool, const PaimonMorScanPlanNode& pnode,
      const DescriptorTbl& descs);
  ~PaimonMorScanNode() override;

  Status Prepare(RuntimeState* state) override;
  Status Open(RuntimeState* state) override;
  Status GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) override;
  void Close(RuntimeState* state) override;

  bool HasRowBatchQueue() const override { return false; }

  /// Columnar run readers call HdfsScanner::GetNext (MT path), which uses
  /// ReachedLimitShared(); match HdfsScanNodeMt's execution model.
  ExecutionModel getExecutionModel() const override { return TASK_BASED; }

  Status AddDiskIoRanges(const std::vector<io::ScanRange*>& ranges,
      EnqueueLocation enqueue_location = EnqueueLocation::TAIL) override;

  /// Exposed for PaimonColumnarRunReader to open Parquet/ORC scanners.
  Status OpenColumnarScanner(
      ScannerContext* context, boost::scoped_ptr<HdfsScanner>* scanner);

  /// Registers a Parquet/ORC data file for ordered-run reading.
  Status RegisterRunFile(int64_t partition_id, const string& path, int64_t file_len,
      THdfsFileFormat::type file_format, HdfsFileDesc** desc);

  /// Wrappers for protected HdfsScanNodeBase / ExecNode helpers used by run readers.
  Status StartNextScanRangeForRun(const std::vector<FilterContext>& filter_ctxs,
      int64_t* reservation, io::ScanRange** scan_range) {
    return StartNextScanRange(filter_ctxs, reservation, scan_range);
  }
  BufferPool::ClientHandle* BufferPoolClientForRun() { return buffer_pool_client(); }

 protected:
  Status GetNextScanRangeToRead(io::ScanRange** scan_range, bool* needs_buffers)
      override;

 private:
  Status OpenAssignedMergeUnits(RuntimeState* state);
  Status MaterializeKeyValue(
      const PaimonKeyValue& kv, Tuple* tuple, MemPool* pool);
  /// Builds dedup or aggregation merge function from thrift metadata.
  Status CreateMergeFunction(std::unique_ptr<PaimonMergeFunction>* out);

  /// Per-instance footer/scan ranges from IssueInitialRanges (not shared MT queue).
  std::deque<io::ScanRange*> pending_ranges_;
  std::unique_ptr<PaimonMorMerger> merger_;
  /// Owns varlen copies produced while aggregating string columns.
  std::unique_ptr<MemPool> merge_varlen_pool_;
  std::vector<const SlotDescriptor*> key_slots_;
  const SlotDescriptor* sequence_slot_ = nullptr;
  const SlotDescriptor* value_kind_slot_ = nullptr;
  const SlotDescriptor* file_pos_slot_ = nullptr;
  string merge_engine_ = "deduplicate";
  /// Captured in Prepare while scan_range_params_ is still valid. Empty MOR
  /// plans may leave that pointer dangling by Open (FindWithDefault default).
  bool no_merge_units_ = false;

  RuntimeProfile::Counter* merge_splits_counter_ = nullptr;
  RuntimeProfile::Counter* merge_files_counter_ = nullptr;
  /// Physical files absorbed into multi-file level>0 concatenated sections.
  RuntimeProfile::Counter* concatenated_section_files_counter_ = nullptr;
  /// 1 when the assigned merge unit used the single-run fast path.
  RuntimeProfile::Counter* single_run_counter_ = nullptr;
  /// Bytes spilled for unordered-run ordering prep (0 until disk spill exists).
  RuntimeProfile::Counter* ordering_spill_bytes_counter_ = nullptr;
};

} // namespace impala

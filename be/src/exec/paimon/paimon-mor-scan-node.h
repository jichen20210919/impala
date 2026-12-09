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
#include <string>
#include <vector>

#include "codegen/codegen-fn-ptr.h"
#include "exec/hdfs-scan-node-base.h"
#include "exec/paimon/paimon-mor-merger.h"
#include "exec/paimon/paimon-parquet-run-reader.h"
#include "gen-cpp/PaimonObjects_generated.h"

namespace impala {

class MemPool;
class PaimonMergeFunction;
class ScalarExprEvaluator;
class TupleRow;

/// Plan-time state for direct NATIVE_HDFS MOR.
class PaimonMorScanPlanNode : public HdfsScanPlanNode {
 public:
  Status Init(const TPlanNode& tnode, FragmentState* state) override;
  Status CreateExecNode(RuntimeState* state, ExecNode** node) const override;
  /// Codegen post-merge EvalConjuncts only. Do not bake filters into run scanners.
  void Codegen(FragmentState* state) override;
  ~PaimonMorScanPlanNode() override {}

  /// Matches ExecNode::EvalConjuncts.
  typedef bool (*EvalConjunctsFn)(
      ScalarExprEvaluator* const* evals, int num_conjuncts, TupleRow* row);
  CodegenFnPtr<EvalConjunctsFn> codegend_eval_conjuncts_fn_;

 private:
  Status CodegenPostMergeEvalConjuncts(FragmentState* state);
};

/// One assigned merge unit is one merger. Several units on this instance are
/// merged one after another. Files from different units are not one heap.
class PaimonMorScanNode : public HdfsScanNodeBase, public PaimonParquetRunHost {
 public:
  PaimonMorScanNode(ObjectPool* pool, const PaimonMorScanPlanNode& pnode,
      const DescriptorTbl& descs);
  ~PaimonMorScanNode() override;

  Status Prepare(RuntimeState* state) override;
  Status Open(RuntimeState* state) override;
  Status GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) override;
  void Close(RuntimeState* state) override;

  bool HasRowBatchQueue() const override { return false; }
  ExecutionModel getExecutionModel() const override { return TASK_BASED; }

  Status AddDiskIoRanges(const std::vector<io::ScanRange*>& ranges,
      EnqueueLocation enqueue_location = EnqueueLocation::TAIL) override;

  HdfsScanNodeBase* scan_node() override { return this; }
  Status RegisterRunFile(int64_t partition_id, const std::string& path,
      int64_t file_len, THdfsFileFormat::type format, HdfsFileDesc** desc)
      override;
  void AddDvRowsSkipped(int64_t n) override;
  Status StartNextScanRangeForRun(const std::vector<FilterContext>& filter_ctxs,
      int64_t* reservation, io::ScanRange** scan_range) override {
    return StartNextScanRange(filter_ctxs, reservation, scan_range);
  }
  BufferPool::ClientHandle* BufferPoolClientForRun() override {
    return buffer_pool_client();
  }
  Status OpenParquetScanner(ScannerContext* context,
      boost::scoped_ptr<HdfsScanner>* scanner) override;

 protected:
  Status GetNextScanRangeToRead(io::ScanRange** scan_range, bool* needs_buffers)
      override;

 private:
  struct OwnedSplit {
    std::string bytes;
    const org::apache::impala::fb::FbPaimonMergeSplit* split = nullptr;
  };

  Status OpenMergeUnit(RuntimeState* state,
      const org::apache::impala::fb::FbPaimonMergeSplit* split);
  /// Dedup, or aggregation from thrift agg_columns. Unknown engines fail.
  Status CreateMergeFunction(std::unique_ptr<PaimonMergeFunction>* out);
  bool RuntimeFiltersPass(TupleRow* row) const;
  bool EvalPostMergeConjuncts(TupleRow* row) const;
  Status MaterializeKeyValue(const PaimonKeyValue& kv, Tuple* tuple, MemPool* pool);

  std::deque<io::ScanRange*> pending_ranges_;
  std::vector<OwnedSplit> owned_splits_;
  /// Merge units assigned to this instance, in scan-range order.
  std::deque<const org::apache::impala::fb::FbPaimonMergeSplit*> pending_units_;
  /// One merger per assigned unit. Drained from the front.
  std::deque<std::unique_ptr<PaimonMorMerger>> mergers_;
  std::vector<const SlotDescriptor*> key_slots_;
  const SlotDescriptor* sequence_slot_ = nullptr;
  const SlotDescriptor* value_kind_slot_ = nullptr;
  const SlotDescriptor* file_pos_slot_ = nullptr;
  /// deduplicate | aggregation. Forced mode never substitutes another engine.
  std::string merge_engine_ = "deduplicate";
  /// Owns varlen copies produced while aggregating string columns.
  std::unique_ptr<MemPool> merge_varlen_pool_;
  bool no_merge_units_ = false;

  /// Owned by the plan node that created this instance.
  const CodegenFnPtr<PaimonMorScanPlanNode::EvalConjunctsFn>&
      codegend_eval_conjuncts_fn_;

  RuntimeProfile::Counter* merge_splits_counter_ = nullptr;
  RuntimeProfile::Counter* merge_files_counter_ = nullptr;
  RuntimeProfile::Counter* dv_rows_skipped_counter_ = nullptr;
};

} // namespace impala

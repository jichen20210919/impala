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

#include "common/global-types.h"
#include "exec/paimon/paimon-scan-plan-node.h"
#include "exec/scan-node.h"
#include "exec/scratch-tuple-batch.h"
#include "gen-cpp/PaimonObjects_types.h"
#include "gen-cpp/control_service.pb.h"
#include "runtime/descriptors.h"

#include <memory>
#include <unordered_set>
#include <vector>

// Arrow headers are not available when cross-compiling to IR (see common/hdfs.h).
#ifndef IR_COMPILE
#include "exec/arrow-converter.h"
#include <arrow/record_batch.h>
#else
namespace arrow {
class Array;
class RecordBatch;
}
#endif

namespace impala {

class MemPool;
class ExecNode;
class RuntimeState;
class Status;
#ifndef IR_COMPILE
// ArrowToTupleConverter comes from arrow-converter.h above.
#else
class ArrowToTupleConverter;
#endif
class PaimonScannerBase;
class PaimonJniScanner;
class PaimonNativeScanner;
class PaimonScannerFactory;

/// Scan node for a Paimon table.
/// The actual reading is delegated to a PaimonScannerBase implementation chosen by the
/// frontend through TPaimonScanNode.paimon_scan_type:
/// - PaimonJniScanner calls into the Paimon Java API through JNI. It works for both
///   data tables and metadata tables. The Java side writes batches of InternalRows to
///   Arrow record batches in off-heap memory and passes the pointers back.
/// - PaimonNativeScanner reads data splits with paimon-cpp in the backend.
/// Both scanners return Arrow C data interface structs. This node imports them and
/// converts Arrow record batches to Impala tuples with ArrowToTupleConverter
/// (IMPALA-14882): columnar conversion into a ScratchTupleBatch, then filtered rows
/// are transferred to the output RowBatch. Bloom runtime filters are evaluated on
/// the materialized rows.
///
/// The flow of scanning is:
/// 1. Open(): create the scanner, prepare it with the splits from the scan ranges and
///    start the scan.
/// 2. GetNext(): fetch the next Arrow batch from the scanner when the current one is
///    consumed, materialize rows into the RowBatch and evaluate runtime filters and
///    conjuncts.
/// 3. Close(): release the current Arrow batch, then close the scanner.
///
/// Note:
///   This scan node can be executed on any executor.
class PaimonScanNode : public ScanNode {
 public:
  PaimonScanNode(
      ObjectPool* pool, const PaimonScanPlanNode& pnode, const DescriptorTbl& descs);
  ~PaimonScanNode() override;

  /// Initializes counters and materialization helpers.
  Status Prepare(RuntimeState* state) override;

  /// Creates the selected scanner and starts the table scan.
  Status Open(RuntimeState* state) override;

  /// Fills the next rowbatch with the results returned by the Paimon scan.
  Status GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) override;

  /// Finalize and close this operator.
  void Close(RuntimeState* state) override;

  /// True when the FE enabled count(*) optimization for this scan.
  bool optimize_count_star() const { return count_star_slot_offset_ != -1; }

  /// True when the FE enabled MIN/MAX metadata optimization for this scan.
  bool optimize_minmax() const { return !minmax_slot_offsets_.empty(); }

  /// True when count(*) and/or MIN/MAX are answered from thrift metadata without
  /// opening a BatchReader.
  bool optimize_stats_agg() const {
    return optimize_count_star() || optimize_minmax();
  }

  /// True when the FE stamped merged_row_count on each split and CreateCountReader
  /// is not needed.
  bool count_star_metadata() const { return count_star_metadata_; }

  int count_star_slot_offset() const { return count_star_slot_offset_; }

  /// Scan ranges that survived runtime-filter split pruning in Open().
  const std::vector<const ScanRangeParamsPB*>& surviving_scan_ranges() const {
    return surviving_scan_ranges_;
  }

 protected:
  /// The TupleId and TupleDescriptor of the tuple that this scan node will populate.
  const TupleId tuple_id_;
  const TupleDescriptor* tuple_desc_ = nullptr;
  const TPaimonScanNode scan_node_;
  /// The table name.
  const std::string table_name_;
  /// Byte offset of the BIGINT count(*) slot, or -1 when the optimization is off.
  const int count_star_slot_offset_;
  /// True when count(*) uses per-range merged_row_count instead of CountReader.
  const bool count_star_metadata_;
  /// Slot offsets and FE-computed values for MIN/MAX metadata optimization.
  const std::vector<int32_t> minmax_slot_offsets_;
  const std::vector<TColumnValue> minmax_values_;
  friend class PaimonScannerBase;
  friend class PaimonJniScanner;
  friend class PaimonNativeScanner;
  friend class PaimonScannerFactory;

 private:
  /// Emits one tuple with count(*) and/or MIN/MAX metadata slots filled, then sets eos.
  Status GetNextWithStatsAggOptimization(
      RuntimeState* state, RowBatch* row_batch, bool* eos);

  /// Sums TPaimonSplit.merged_row_count from the assigned scan ranges.
  Status SumMergedRowCountsFromRanges(int64_t* row_count);

  /// Writes a thrift column value into 'tuple' at 'slot_desc'.
  Status WriteMinMaxSlot(
      Tuple* tuple, const SlotDescriptor* slot_desc, const TColumnValue& value);

  /// Writes a partition column value into 'tuple' at 'slot_desc', copying strings into
  /// 'pool'.
  Status WritePartitionColumnSlot(Tuple* tuple, const SlotDescriptor* slot_desc,
      const TColumnValue& value, MemPool* pool);

  /// Drops scan ranges rejected by partition- or bucket-bound runtime filters.
  Status PruneSurvivingScanRanges(RuntimeState* state);

  /// Computes the bucket ids allowed by bucket-bound IN_LIST runtime filters.
  Status ComputeAllowedBuckets(std::unordered_set<int32_t>* allowed_buckets,
      bool* bucket_prune_active);

  /// Returns false if partition-bound runtime filters reject 'split'.
  bool PartitionPassesRuntimeFilters(const TPaimonSplit& split, MemPool* pool);

  /// Returns false if bucket pruning is active and 'bucket_id' is not allowed.
  bool BucketPassesRuntimeFilters(int32_t bucket_id) const;
  /// Scanner that produces Arrow batches, either through JNI or paimon-cpp.
  std::shared_ptr<PaimonScannerBase> scanner_;

  /// Values from arrow record batch will be written into this scratch batch first,
  /// and rows will be added to row batch from this scratch batch.
  std::unique_ptr<ScratchTupleBatch> scratch_batch_;

  /// Converts the arrow record batches into the tuples of 'scratch_batch_'.
  std::unique_ptr<ArrowToTupleConverter> arrow_converter_;

  /// Reference to the codegened ProcessScratchBatch owned by the PaimonScanPlanNode.
  const CodegenFnPtr<PaimonScanPlanNode::ProcessScratchBatchFn>&
      codegend_process_scratch_batch_fn_;

  /// Fetch the next arrow record batch from the scanner when needed.
  /// Sets *is_empty_batch to true when no more batches are available.
  Status GetNextBatch(RuntimeState* state, bool* is_empty_batch);

  /// Converts the next rows of the current arrow batch into 'scratch_batch_', fetching
  /// a new arrow batch first if the current one is consumed. Sets *eos to true if there
  /// are no more batches. With late materialization, only filter/conjunct slots are
  /// written here; remaining slots are filled in TransferToRowBatch() for survivors.
  Status FillScratchBatch(RuntimeState* state, bool* eos);

  /// Adds the rows of 'scratch_batch_' that pass the runtime filters and conjuncts to
  /// 'row_batch' until either is exhausted, the limit is reached or the row batch is
  /// full. With late materialization, materializes non-filter slots for surviving rows
  /// before transferring ownership.
  Status TransferToRowBatch(RowBatch* row_batch);

  /// Collects SlotIds referenced by conjuncts and runtime filter exprs, then partitions
  /// materializable slots into filter vs non-filter for late materialization.
  void InitLateMaterializationSlots();

  /// Writes non-filter slots for selected rows in scratch indices [start_idx, end_idx).
  Status MaterializeNonFilterSlots(int start_idx, int end_idx);

  /// Filters 'scratch_batch_' into 'dst_batch', setting selected_rows. Returns the number
  /// of surviving tuples. Codegen replaces EvalConjuncts; runtime filters stay
  /// interpreted.
  int ProcessScratchBatch(RowBatch* dst_batch);

  /// Calls the codegen'd ProcessScratchBatch when available, else the interpreted path.
  int ProcessScratchBatchCodegenOrInterpret(RowBatch* dst_batch);

  /// Moves the leading '_VALUE_KIND' column of the current arrow batch to
  /// 'row_kind_array_' if the scanner reads the row kind.
  Status ExtractRowKind();

  /// Writes ROW__KIND STRING slots from 'row_kind_array_' into 'num_rows' tuples
  /// starting at 'tuple_mem', using rows [start_row, start_row + num_rows).
  Status WriteRowKindSlots(int64_t start_row, int num_rows, uint8_t* tuple_mem);

  /// Writes INPUT__FILE__NAME / FILE__POSITION / PARTITION__VALUE__SERIALIZED /
  /// BUCKET_ID from the first surviving TPaimonSplit into 'num_rows' tuples.
  Status WriteSplitMetadataSlots(int num_rows, uint8_t* tuple_mem);

  /// Loads metadata from the first surviving scan range for virtual columns.
  Status InitSplitMetadataFromRanges();

  /// Returns false if any runtime filter rejects 'row'.
  bool EvalRuntimeFilters(TupleRow* row);

  /// Adds the rows counted since the last call to the runtime filter profiles.
  void UpdateFilterStats();

  /// Per runtime filter counts of rows checked and rejected, indexed like
  /// 'filter_ctxs_'.
  std::vector<int64_t> filter_rows_considered_;
  std::vector<int64_t> filter_rows_rejected_;

  /// Indicates whether the splits are empty. If so, the scanner is not created and
  /// GetNext() returns eos directly.
  bool splits_empty_;

  /// Assigned ranges that survived runtime-filter split pruning.
  std::vector<const ScanRangeParamsPB*> surviving_scan_ranges_;

  /// Bucket ids allowed by bucket-key IN_LIST filters; used when bucket_prune_active_.
  std::unordered_set<int32_t> allowed_buckets_;
  bool bucket_prune_active_ = false;

  /// True after GetNextWithCountStarOptimization() has emitted its single row.
  bool count_star_done_ = false;

  RuntimeProfile::Counter* splits_skipped_by_rf_counter_ = nullptr;

  /// Profile counter for the BIGINT returned by the count(*) optimization.
  RuntimeProfile::Counter* count_star_rows_counter_ = nullptr;

  /// Cached metadata from the first surviving TPaimonSplit for virtual columns.
  bool split_metadata_ready_ = false;
  bool has_input_file_name_ = false;
  std::string input_file_name_;
  bool has_bucket_id_ = false;
  int32_t bucket_id_ = -1;
  bool has_partition_bytes_ = false;
  std::string partition_bytes_;
  /// Next FILE__POSITION value within this scan node.
  int64_t next_file_position_ = 0;

  /// current unconsumed arrow record batch.
  std::shared_ptr<arrow::RecordBatch> paimon_arrow_record_batch_holder_;
  /// INT8 '_VALUE_KIND' column extracted from the current batch when ROW__KIND is
  /// selected. Null when the scanner does not read the row kind.
  std::shared_ptr<arrow::Array> row_kind_array_;
  /// Index of the first row in 'paimon_arrow_record_batch_holder_' that has not been
  /// converted into 'scratch_batch_' yet.
  int arrow_batch_row_idx_ = 0;
  /// Arrow row index corresponding to scratch_batch_ tuple 0 for the current fill.
  int scratch_arrow_start_row_ = 0;

  /// Slot indices (into tuple_desc_->slots()) for late materialization. When both
  /// vectors are non-empty, FillScratchBatch converts only filter slots and
  /// TransferToRowBatch fills the rest for surviving rows.
  std::vector<int> filter_slot_indices_;
  std::vector<int> non_filter_slot_indices_;
  bool late_materialization_enabled_ = false;
  /// Max gap between selected rows that is still filled as one contiguous convert
  /// (same idea as parquet_late_materialization_threshold).
  int32_t late_materialization_threshold_ = 20;

  /// Paimon scan specific counters.
  RuntimeProfile::Counter* scan_open_timer_;
  RuntimeProfile::Counter* paimon_api_scan_timer_;
};

} // namespace impala

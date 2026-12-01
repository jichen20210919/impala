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

#include "exec/paimon/paimon-scan-node.h"
#include "common/status.h"
#include "exec/paimon/paimon-bucket-pruner.h"
#include "exec/arrow-converter.h"
#include "exec/exec-node-util.h"
#include "exec/exec-node.inline.h"
#include "exec/filter-context.h"
#include "exec/paimon/paimon-native-util.h"
#include "exec/paimon/paimon-scanner-factory.h"
#include "exec/paimon/paimon-scan-plan-node.h"
#include "exec/scratch-tuple-batch.h"
#include "exprs/scalar-expr.h"
#include "gen-cpp/common.pb.h"
#include "gen-cpp/PaimonObjects_types.h"
#include "runtime/date-value.h"
#include "runtime/mem-pool.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-filter.inline.h"
#include "gutil/strings/substitute.h"
#include "runtime/runtime-state.h"
#include "runtime/string-value.inline.h"
#include "runtime/tuple-row.h"
#include "service/hs2-util.h"
#include "util/in-list-filter.h"
#include "util/runtime-profile-counters.h"
#include "rpc/thrift-util.h"

#include <algorithm>
#include <unordered_set>

#include <arrow/array.h>
#include <arrow/c/bridge.h>
#include <boost/algorithm/string/predicate.hpp>
#include <glog/logging.h>

#include "common/names.h"

namespace impala {

namespace {

void ColumnValuePBToThrift(const ColumnValuePB& pb, TColumnValue* out) {
  if (pb.has_bool_val()) out->__set_bool_val(pb.bool_val());
  if (pb.has_byte_val()) out->__set_byte_val(static_cast<int8_t>(pb.byte_val()));
  if (pb.has_short_val()) out->__set_short_val(static_cast<int16_t>(pb.short_val()));
  if (pb.has_int_val()) out->__set_int_val(pb.int_val());
  if (pb.has_long_val()) out->__set_long_val(pb.long_val());
  if (pb.has_double_val()) out->__set_double_val(pb.double_val());
  if (pb.has_string_val()) out->__set_string_val(pb.string_val());
  if (pb.has_binary_val()) out->__set_binary_val(pb.binary_val());
  if (pb.has_date_val()) out->__set_date_val(pb.date_val());
}

} // namespace

/// Name of the row kind column that holds the row kind of each record. The JNI scanner
/// may lower case it, so it is compared case insensitively.
static const char* VALUE_KIND_COLUMN = "_VALUE_KIND";

/// Values of ROW__KIND, indexed by the Paimon row kind byte value.
constexpr int NUM_ROW_KINDS = 4;
static const char* ROW_KIND_NAMES[NUM_ROW_KINDS] = {"+I", "-U", "+U", "-D"};

PaimonScanNode::PaimonScanNode(
    ObjectPool* pool, const PaimonScanPlanNode& pnode, const DescriptorTbl& descs)
  : ScanNode(pool, pnode, descs),
    tuple_id_(pnode.tnode_->paimon_table_scan_node.tuple_id),
    scan_node_(pnode.tnode_->paimon_table_scan_node),
    table_name_(pnode.tnode_->paimon_table_scan_node.table_name),
    count_star_slot_offset_(
        pnode.tnode_->paimon_table_scan_node.__isset.count_star_slot_offset ?
            pnode.tnode_->paimon_table_scan_node.count_star_slot_offset :
            -1),
    count_star_metadata_(
        pnode.tnode_->paimon_table_scan_node.__isset.count_star_metadata
        && pnode.tnode_->paimon_table_scan_node.count_star_metadata),
    minmax_slot_offsets_(
        pnode.tnode_->paimon_table_scan_node.__isset.minmax_slot_offsets ?
            pnode.tnode_->paimon_table_scan_node.minmax_slot_offsets :
            std::vector<int32_t>()),
    minmax_values_(
        pnode.tnode_->paimon_table_scan_node.__isset.minmax_values ?
            pnode.tnode_->paimon_table_scan_node.minmax_values :
            std::vector<TColumnValue>()),
    codegend_process_scratch_batch_fn_(pnode.codegend_process_scratch_batch_fn_),
    splits_empty_(false) {
  DCHECK_EQ(minmax_slot_offsets_.size(), minmax_values_.size());
}

PaimonScanNode::~PaimonScanNode() = default;

Status PaimonScanNode::Prepare(RuntimeState* state) {
  RETURN_IF_ERROR(ScanNode::Prepare(state));
  DCHECK(scan_range_params_ != NULL)
      << "Must call SetScanRanges() before calling Prepare()";

  scan_open_timer_ = ADD_TIMER(runtime_profile(), "ScanOpenTime");
  paimon_api_scan_timer_ = ADD_TIMER(runtime_profile(), "PaimonApiScanTime");
  // Only native scans read data files through the IoMgr.
  if (scan_node_.paimon_scan_type == TPaimonScanType::PAIMON_SCAN_NATIVE) {
    AddBytesReadCounters();
  }
  if (optimize_count_star()) {
    count_star_rows_counter_ =
        ADD_COUNTER(runtime_profile(), "PaimonCountStarRows", TUnit::UNIT);
  }

  tuple_desc_ = state->desc_tbl().GetTupleDescriptor(tuple_id_);
  if (tuple_desc_ == nullptr) {
    return Status(
        "Failed to get tuple descriptor, tuple id: " + std::to_string(tuple_id_));
  }

  splits_empty_ = scan_range_params_->empty();
  for (FilterContext& ctx : filter_ctxs_) {
    ctx.stats->RegisterCounterGroup(FilterStats::ROWS_KEY);
    ctx.stats->RegisterCounterGroup(FilterStats::SPLITS_KEY);
  }
  splits_skipped_by_rf_counter_ =
      ADD_COUNTER(runtime_profile(), "PaimonSplitsSkippedByRuntimeFilter", TUnit::UNIT);
  filter_rows_considered_.resize(filter_ctxs_.size());
  filter_rows_rejected_.resize(filter_ctxs_.size());

  // Stats-agg metadata (count metadata and/or min/max) does not need Arrow conversion.
  // CountReader still needs a scanner but not scratch batches.
  if (!optimize_stats_agg()) {
    scratch_batch_.reset(
        new ScratchTupleBatch(*tuple_desc_, state->batch_size(), mem_tracker()));
    arrow_converter_.reset(new ArrowToTupleConverter(tuple_desc_));
    // Long strings borrow Arrow buffers until TransferToRowBatch materializes survivors.
    arrow_converter_->set_zero_copy_strings(true);
    RETURN_IF_ERROR(arrow_converter_->Init(state));
    late_materialization_threshold_ =
        state->query_options().parquet_late_materialization_threshold;
    InitLateMaterializationSlots();
  }
  return Status::OK();
}

void PaimonScanNode::InitLateMaterializationSlots() {
  filter_slot_indices_.clear();
  non_filter_slot_indices_.clear();
  late_materialization_enabled_ = false;
  // Negative threshold disables late materialization (same as Parquet).
  if (late_materialization_threshold_ < 0) return;

  unordered_set<SlotId> filter_slot_ids;
  vector<SlotId> slot_ids;
  auto collect = [&](const vector<ScalarExpr*>& exprs) {
    for (ScalarExpr* expr : exprs) {
      slot_ids.clear();
      expr->GetSlotIds(&slot_ids);
      filter_slot_ids.insert(slot_ids.begin(), slot_ids.end());
    }
  };
  collect(conjuncts_);
  collect(filter_exprs_);
  if (filter_slot_ids.empty()) return;

  const vector<SlotDescriptor*>& slots = tuple_desc_->slots();
  for (int i = 0; i < slots.size(); ++i) {
    const SlotDescriptor* slot = slots[i];
    // Virtual slots written outside ConvertSlots (ROW__KIND, file metadata). Paimon
    // row_id / sequence_number are converted from Arrow and participate here.
    const bool is_row_tracking =
        slot->virtual_column_type() == TVirtualColumnType::PAIMON_ROW_ID
        || slot->virtual_column_type()
            == TVirtualColumnType::PAIMON_SEQUENCE_NUMBER;
    if (slot->IsVirtual() && !is_row_tracking) continue;
    if (filter_slot_ids.count(slot->id()) > 0) {
      filter_slot_indices_.push_back(i);
    } else {
      non_filter_slot_indices_.push_back(i);
    }
  }
  late_materialization_enabled_ =
      !filter_slot_indices_.empty() && !non_filter_slot_indices_.empty();
}

Status PaimonScanNode::Open(RuntimeState* state) {
  SCOPED_TIMER(scan_open_timer_);
  RETURN_IF_ERROR(ScanNode::Open(state));
  if (splits_empty_) return Status::OK();
  // Metadata-only stats agg: thrift values / merged_row_count, no BatchReader.
  if (optimize_minmax() || (optimize_count_star() && count_star_metadata())) {
    return Status::OK();
  }
  if (!filter_ctxs_.empty()) WaitForRuntimeFilters(state, filter_ctxs_);
  RETURN_IF_ERROR(PruneSurvivingScanRanges(state));
  if (splits_empty_) return Status::OK();
  scanner_.reset(PaimonScannerFactory::CreateScanner(state, *this));
  RETURN_IF_ERROR(scanner_->Prepare(state));
  RETURN_IF_ERROR(scanner_->Init(state));
  SCOPED_TIMER(paimon_api_scan_timer_);
  RETURN_IF_ERROR(scanner_->ScanTable(state));
  return Status::OK();
}

Status PaimonScanNode::GetNextBatch(RuntimeState* state, bool* is_empty_batch) {
  SCOPED_TIMER(paimon_api_scan_timer_);
  struct ArrowArray* array;
  struct ArrowSchema* schema;
  long row_count;

  DCHECK(is_empty_batch != nullptr);

  // JNI scanner tracks off-heap usage inside GetNextBatchDirect().
  RETURN_IF_ERROR(scanner_->GetNextBatchDirect(
      state, &array, &schema, &row_count, scanner_->GetNextBatchArg(state)));

  *is_empty_batch = false;
  if (row_count > 0) {
    auto import_result = arrow::ImportRecordBatch(array, schema);
    /// since the result type is arrow::Status, need to check status manually
    /// without using macro RETURN_IF_ERROR
    if (!import_result.ok()) {
      return Status(import_result.status().message());
    }
    paimon_arrow_record_batch_holder_ = import_result.ValueUnsafe();
    RETURN_IF_ERROR(ExtractRowKind());
    RETURN_IF_ERROR(scanner_->NormalizeBatch(&paimon_arrow_record_batch_holder_));
    DCHECK_EQ(row_count, paimon_arrow_record_batch_holder_->num_rows());
  } else {
    /// No more batches to fetch.
    paimon_arrow_record_batch_holder_ = nullptr;
    row_kind_array_ = nullptr;
  }

  *is_empty_batch = row_count == 0;
  return Status::OK();
}

Status PaimonScanNode::ExtractRowKind() {
  row_kind_array_ = nullptr;
  if (!scanner_->read_row_kind()) return Status::OK();
  const std::shared_ptr<arrow::RecordBatch>& batch = paimon_arrow_record_batch_holder_;
  if (batch->num_columns() == 0
      || !boost::iequals(batch->column_name(0), VALUE_KIND_COLUMN)) {
    return Status(Substitute("Paimon batch for table $0 should start with a row kind "
        "column '$1'", table_name_, VALUE_KIND_COLUMN));
  }
  if (batch->column(0)->type_id() != arrow::Type::INT8) {
    return Status(Substitute("Paimon batch for table $0 should start with an INT8 row "
        "kind column '$1', got Arrow type $2", table_name_, VALUE_KIND_COLUMN,
        batch->column(0)->type()->ToString()));
  }
  row_kind_array_ = batch->column(0);
  // Strip the column so that ArrowToTupleConverter only sees table columns.
  auto remove_result = batch->RemoveColumn(0);
  if (!remove_result.ok()) return Status(remove_result.status().message());
  paimon_arrow_record_batch_holder_ = remove_result.ValueUnsafe();
  return Status::OK();
}

Status PaimonScanNode::WriteRowKindSlots(
    int64_t start_row, int num_rows, uint8_t* tuple_mem) {
  DCHECK(row_kind_array_ != nullptr);
  DCHECK_EQ(row_kind_array_->type_id(), arrow::Type::INT8);
  const int8_t* values =
      static_cast<const arrow::Int8Array&>(*row_kind_array_).raw_values();
  const int tuple_size = tuple_desc_->byte_size();
  for (const SlotDescriptor* slot_desc : tuple_desc_->slots()) {
    if (slot_desc->virtual_column_type() != TVirtualColumnType::PAIMON_ROW_KIND) {
      continue;
    }
    DCHECK_EQ(slot_desc->type().type, TYPE_STRING);
    for (int i = 0; i < num_rows; ++i) {
      const int8_t kind = values[start_row + i];
      if (UNLIKELY(kind < 0 || kind >= NUM_ROW_KINDS)) {
        return Status(Substitute("Invalid Paimon row kind $0", static_cast<int>(kind)));
      }
      Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + i * tuple_size);
      // The values are stored inline, so the tuple doesn't point to static memory.
      *reinterpret_cast<StringValue*>(tuple->GetSlot(slot_desc->tuple_offset())) =
          StringValue::MakeSmallStringFrom(StringValue(ROW_KIND_NAMES[kind]));
    }
  }
  return Status::OK();
}

Status PaimonScanNode::InitSplitMetadataFromRanges() {
  if (split_metadata_ready_) return Status::OK();
  split_metadata_ready_ = true;
  has_input_file_name_ = false;
  has_bucket_id_ = false;
  has_partition_bytes_ = false;
  next_file_position_ = 0;
  if (surviving_scan_ranges_.empty()) return Status::OK();
  TPaimonSplit t_split;
  RETURN_IF_ERROR(ParsePaimonSplit(surviving_scan_ranges_[0]->scan_range().paimon_split(),
      &t_split));
  if (t_split.__isset.input_file_name && !t_split.input_file_name.empty()) {
    has_input_file_name_ = true;
    input_file_name_ = t_split.input_file_name;
  }
  if (t_split.__isset.bucket_id) {
    has_bucket_id_ = true;
    bucket_id_ = t_split.bucket_id;
  }
  if (t_split.__isset.partition_values && !t_split.partition_values.empty()) {
    TPaimonColumnValueList value_list;
    value_list.values = t_split.partition_values;
    RETURN_IF_ERROR(ThriftSerializer(false).SerializeToString(
        &value_list, &partition_bytes_));
    has_partition_bytes_ = true;
  }
  return Status::OK();
}

Status PaimonScanNode::WriteSplitMetadataSlots(int num_rows, uint8_t* tuple_mem) {
  RETURN_IF_ERROR(InitSplitMetadataFromRanges());
  const int tuple_size = tuple_desc_->byte_size();
  for (const SlotDescriptor* slot_desc : tuple_desc_->slots()) {
    switch (slot_desc->virtual_column_type()) {
      case TVirtualColumnType::INPUT_FILE_NAME: {
        DCHECK_EQ(slot_desc->type().type, TYPE_STRING);
        for (int i = 0; i < num_rows; ++i) {
          Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + i * tuple_size);
          if (!has_input_file_name_) {
            tuple->SetNull(slot_desc->null_indicator_offset());
            continue;
          }
          char* buf = reinterpret_cast<char*>(
              scratch_batch_->aux_mem_pool.Allocate(input_file_name_.size()));
          memcpy(buf, input_file_name_.data(), input_file_name_.size());
          *reinterpret_cast<StringValue*>(tuple->GetSlot(slot_desc->tuple_offset())) =
              StringValue(buf, input_file_name_.size());
        }
        break;
      }
      case TVirtualColumnType::FILE_POSITION: {
        DCHECK_EQ(slot_desc->type().type, TYPE_BIGINT);
        for (int i = 0; i < num_rows; ++i) {
          Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + i * tuple_size);
          *reinterpret_cast<int64_t*>(tuple->GetSlot(slot_desc->tuple_offset())) =
              next_file_position_ + i;
        }
        break;
      }
      case TVirtualColumnType::BUCKET_ID: {
        DCHECK_EQ(slot_desc->type().type, TYPE_INT);
        for (int i = 0; i < num_rows; ++i) {
          Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + i * tuple_size);
          if (!has_bucket_id_) {
            tuple->SetNull(slot_desc->null_indicator_offset());
            continue;
          }
          *reinterpret_cast<int32_t*>(tuple->GetSlot(slot_desc->tuple_offset())) =
              bucket_id_;
        }
        break;
      }
      case TVirtualColumnType::PARTITION_VALUE_SERIALIZED: {
        DCHECK_EQ(slot_desc->type().type, TYPE_STRING);
        for (int i = 0; i < num_rows; ++i) {
          Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + i * tuple_size);
          if (!has_partition_bytes_) {
            tuple->SetNull(slot_desc->null_indicator_offset());
            continue;
          }
          char* buf = reinterpret_cast<char*>(
              scratch_batch_->aux_mem_pool.Allocate(partition_bytes_.size()));
          memcpy(buf, partition_bytes_.data(), partition_bytes_.size());
          *reinterpret_cast<StringValue*>(tuple->GetSlot(slot_desc->tuple_offset())) =
              StringValue(buf, partition_bytes_.size());
        }
        break;
      }
      default:
        break;
    }
  }
  next_file_position_ += num_rows;
  return Status::OK();
}

Status PaimonScanNode::FillScratchBatch(RuntimeState* state, bool* eos) {
  // Fetch a new arrow batch if the current one is fully converted.
  if (paimon_arrow_record_batch_holder_ == nullptr
      || arrow_batch_row_idx_ >= paimon_arrow_record_batch_holder_->num_rows()) {
    bool is_empty_batch;
    RETURN_IF_ERROR(GetNextBatch(state, &is_empty_batch));
    if (is_empty_batch) {
      *eos = true;
      return Status::OK();
    }
    arrow_batch_row_idx_ = 0;
  }

  // Start a new scratch batch.
  RETURN_IF_ERROR(scratch_batch_->Reset(state));

  // The scratch batch may hold fewer rows than the arrow batch.
  int num_rows = std::min<int64_t>(scratch_batch_->capacity,
      paimon_arrow_record_batch_holder_->num_rows() - arrow_batch_row_idx_);
  int end_row_idx = arrow_batch_row_idx_ + num_rows;
  scratch_arrow_start_row_ = arrow_batch_row_idx_;

  if (late_materialization_enabled_) {
    RETURN_IF_ERROR(arrow_converter_->ConvertSlots(*paimon_arrow_record_batch_holder_,
        arrow_batch_row_idx_, end_row_idx, scratch_batch_->tuple_mem,
        &scratch_batch_->aux_mem_pool, filter_slot_indices_, /*clear_tuples=*/true));
  } else {
    RETURN_IF_ERROR(arrow_converter_->Convert(*paimon_arrow_record_batch_holder_,
        arrow_batch_row_idx_, end_row_idx, scratch_batch_->tuple_mem,
        &scratch_batch_->aux_mem_pool));
  }
  if (row_kind_array_ != nullptr) {
    RETURN_IF_ERROR(
        WriteRowKindSlots(arrow_batch_row_idx_, num_rows, scratch_batch_->tuple_mem));
  }
  if (scanner_->read_split_metadata()) {
    RETURN_IF_ERROR(WriteSplitMetadataSlots(num_rows, scratch_batch_->tuple_mem));
  }

  arrow_batch_row_idx_ = end_row_idx;
  scratch_batch_->num_tuples = num_rows;
  COUNTER_ADD(rows_read_counter(), num_rows);
  return Status::OK();
}

Status PaimonScanNode::MaterializeNonFilterSlots(int start_idx, int end_idx) {
  DCHECK(late_materialization_enabled_);
  DCHECK(paimon_arrow_record_batch_holder_ != nullptr);
  DCHECK_GE(start_idx, 0);
  DCHECK_LE(end_idx, scratch_batch_->num_tuples);
  if (start_idx >= end_idx) return Status::OK();

  const int tuple_size = scratch_batch_->tuple_byte_size;
  const bool* selected = scratch_batch_->selected_rows.get();
  const int threshold = late_materialization_threshold_;
  int run_start = -1;
  int run_last = -1;
  auto flush_run = [&]() -> Status {
    if (run_start < 0) return Status::OK();
    const int arrow_start = scratch_arrow_start_row_ + run_start;
    const int arrow_end = scratch_arrow_start_row_ + run_last + 1;
    uint8_t* tuple_mem = scratch_batch_->tuple_mem + run_start * tuple_size;
    RETURN_IF_ERROR(arrow_converter_->ConvertSlots(*paimon_arrow_record_batch_holder_,
        arrow_start, arrow_end, tuple_mem, &scratch_batch_->aux_mem_pool,
        non_filter_slot_indices_, /*clear_tuples=*/false));
    run_start = -1;
    run_last = -1;
    return Status::OK();
  };
  for (int i = start_idx; i < end_idx; ++i) {
    if (!selected[i]) continue;
    if (run_start < 0) {
      run_start = i;
      run_last = i;
    } else if (i - run_last <= threshold) {
      run_last = i;
    } else {
      RETURN_IF_ERROR(flush_run());
      run_start = i;
      run_last = i;
    }
  }
  return flush_run();
}

Status PaimonScanNode::TransferToRowBatch(RowBatch* row_batch) {
  // This function must not be called when the output batch is already full.
  DCHECK_LT(row_batch->num_rows(), row_batch->capacity());
  DCHECK_EQ(row_batch->row_desc()->tuple_descriptors().size(), 1);
  // Empty projection (e.g. COUNT(*)): no tuple data and no filters/conjuncts on slots.
  // Match HdfsColumnarScanner::FilterScratchBatch — avoid ProcessScratchBatch, which
  // divides by tuple_byte_size.
  if (scratch_batch_->tuple_byte_size == 0) {
    Tuple** output_row =
        reinterpret_cast<Tuple**>(row_batch->GetRow(row_batch->num_rows()));
    DCHECK(filter_ctxs_.empty());
    DCHECK(conjunct_evals_.empty());
    int num_tuples = std::min(row_batch->capacity() - row_batch->num_rows(),
        scratch_batch_->num_tuples - scratch_batch_->tuple_idx);
    memset(output_row, 0, num_tuples * sizeof(Tuple*));
    scratch_batch_->tuple_idx += num_tuples;
    DCHECK_EQ(0, scratch_batch_->total_allocated_bytes());
    for (int i = 0; i < num_tuples; ++i) IncrementNumRowsReturned(1);
    row_batch->CommitRows(num_tuples);
    return Status::OK();
  }
  const int start_idx = scratch_batch_->tuple_idx;
  const int num_rows_added = ProcessScratchBatchCodegenOrInterpret(row_batch);
  if (late_materialization_enabled_ && num_rows_added > 0) {
    // Fill remaining slots only for rows that survived filters/conjuncts.
    RETURN_IF_ERROR(MaterializeNonFilterSlots(start_idx, scratch_batch_->tuple_idx));
  }
  if (arrow_converter_->zero_copy_strings() && num_rows_added > 0) {
    // Deep-copy surviving long strings into aux_mem_pool before they leave the
    // Arrow batch lifetime. Filtered rows keep Arrow pointers and are never copied.
    RETURN_IF_ERROR(arrow_converter_->MaterializeExternalStringSlots(
        scratch_batch_->tuple_mem, scratch_batch_->tuple_byte_size, start_idx,
        scratch_batch_->tuple_idx, scratch_batch_->selected_rows.get(),
        &scratch_batch_->aux_mem_pool));
  }
  scratch_batch_->FinalizeTupleTransfer(row_batch, num_rows_added);
  row_batch->CommitRows(num_rows_added);
  return Status::OK();
}

int PaimonScanNode::ProcessScratchBatchCodegenOrInterpret(RowBatch* dst_batch) {
  PaimonScanPlanNode::ProcessScratchBatchFn fn =
      codegend_process_scratch_batch_fn_.load();
  if (fn != nullptr) return fn(this, dst_batch);
  return ProcessScratchBatch(dst_batch);
}

Status PaimonScanNode::SumMergedRowCountsFromRanges(int64_t* row_count) {
  DCHECK(row_count != nullptr);
  DCHECK(count_star_metadata());
  *row_count = 0;
  if (splits_empty_) return Status::OK();
  // Prefer ranges that survived runtime-filter pruning; fall back when pruning
  // was not run (e.g. Open short-circuited before WaitForRuntimeFilters).
  const bool use_surviving = !surviving_scan_ranges_.empty();
  auto add_range = [&](const ScanRangeParamsPB& params) -> Status {
    DCHECK(params.scan_range().has_paimon_split());
    TPaimonSplit t_split;
    RETURN_IF_ERROR(ParsePaimonSplit(params.scan_range().paimon_split(), &t_split));
    if (!t_split.__isset.merged_row_count) {
      return Status(strings::Substitute(
          "Missing merged_row_count on Paimon split for metadata count(*) of $0",
          table_name_));
    }
    *row_count += t_split.merged_row_count;
    return Status::OK();
  };
  if (use_surviving) {
    for (const ScanRangeParamsPB* params : surviving_scan_ranges_) {
      RETURN_IF_ERROR(add_range(*params));
    }
  } else if (scan_range_params_ != nullptr) {
    for (const ScanRangeParamsPB& params : *scan_range_params_) {
      RETURN_IF_ERROR(add_range(params));
    }
  }
  return Status::OK();
}

Status PaimonScanNode::WritePartitionColumnSlot(Tuple* tuple,
    const SlotDescriptor* slot_desc, const TColumnValue& value, MemPool* pool) {
  DCHECK(tuple != nullptr);
  DCHECK(slot_desc != nullptr);
  const ColumnType& type = slot_desc->type();
  const bool is_null = !isOneFieldSet(value);
  if (is_null) {
    tuple->SetNull(slot_desc->null_indicator_offset());
    return Status::OK();
  }
  tuple->SetNotNull(slot_desc->null_indicator_offset());
  void* slot = tuple->GetSlot(slot_desc->tuple_offset());
  switch (type.type) {
    case TYPE_BOOLEAN:
      *reinterpret_cast<bool*>(slot) = value.bool_val;
      break;
    case TYPE_TINYINT:
      *reinterpret_cast<int8_t*>(slot) = value.byte_val;
      break;
    case TYPE_SMALLINT:
      *reinterpret_cast<int16_t*>(slot) = value.short_val;
      break;
    case TYPE_INT:
      *reinterpret_cast<int32_t*>(slot) = value.int_val;
      break;
    case TYPE_BIGINT:
      *reinterpret_cast<int64_t*>(slot) = value.long_val;
      break;
    case TYPE_FLOAT:
      *reinterpret_cast<float*>(slot) = static_cast<float>(value.double_val);
      break;
    case TYPE_DOUBLE:
      *reinterpret_cast<double*>(slot) = value.double_val;
      break;
    case TYPE_DATE:
      *reinterpret_cast<DateValue*>(slot) = DateValue(value.date_val);
      break;
    case TYPE_STRING:
    case TYPE_VARCHAR:
    case TYPE_CHAR: {
      StringValue* sv = reinterpret_cast<StringValue*>(slot);
      if (value.__isset.string_val) {
        const string& s = value.string_val;
        char* copy = reinterpret_cast<char*>(pool->Allocate(s.size()));
        memcpy(copy, s.data(), s.size());
        sv->Assign(copy, s.size());
      } else {
        return Status("Missing string_val for Paimon partition column");
      }
      break;
    }
    default:
      return Status(strings::Substitute(
          "Unsupported Paimon partition column type $0", type.DebugString()));
  }
  return Status::OK();
}

Status PaimonScanNode::ComputeAllowedBuckets(
    std::unordered_set<int32_t>* allowed_buckets, bool* bucket_prune_active) {
  DCHECK(allowed_buckets != nullptr);
  DCHECK(bucket_prune_active != nullptr);
  *bucket_prune_active = false;
  allowed_buckets->clear();

  if (!scan_node_.__isset.fixed_bucket_count || scan_node_.fixed_bucket_count <= 0) {
    return Status::OK();
  }
  bool any_bucket_rf = false;
  for (const FilterContext& ctx : filter_ctxs_) {
    if (ctx.filter->IsBoundByPaimonBucketKeys(id_)) any_bucket_rf = true;
  }
  if (!any_bucket_rf) return Status::OK();

  std::string table_obj;
  if (scan_node_.__isset.paimon_table_obj_for_bucket_rf) {
    table_obj = scan_node_.paimon_table_obj_for_bucket_rf;
  } else if (scan_node_.__isset.jni_scan_setting) {
    table_obj = scan_node_.jni_scan_setting.paimon_table_obj;
  }
  if (table_obj.empty()) {
    return Status("Missing Paimon table object for bucket runtime-filter pruning");
  }
  if (!scan_node_.__isset.bucket_key_field_indexes
      || scan_node_.bucket_key_field_indexes.empty()) {
    return Status("Missing bucket key field indexes for Paimon bucket runtime filters");
  }
  const int bucket_key_field_index = scan_node_.bucket_key_field_indexes[0];
  const int num_buckets = scan_node_.fixed_bucket_count;

  bool have_intersection = false;
  for (const FilterContext& ctx : filter_ctxs_) {
    if (!ctx.filter->IsBoundByPaimonBucketKeys(id_)) continue;
    if (!ctx.filter->HasFilter() || ctx.filter->AlwaysTrue()) continue;
    if (ctx.filter->AlwaysFalse()) {
      *bucket_prune_active = true;
      return Status::OK();
    }
    InListFilter* in_list = ctx.filter->get_in_list_filter();
    if (in_list == nullptr) continue;
    *bucket_prune_active = true;

    InListFilterPB in_list_pb;
    InListFilter::ToProtobuf(in_list, &in_list_pb);
    TPaimonColumnValueList value_list;
    for (const ColumnValuePB& pb : in_list_pb.value()) {
      TColumnValue tv;
      ColumnValuePBToThrift(pb, &tv);
      value_list.values.push_back(std::move(tv));
    }
    std::string values_thrift;
    RETURN_IF_ERROR(ThriftSerializer(false).SerializeToString(&value_list, &values_thrift));

    std::unordered_set<int32_t> filter_buckets;
    RETURN_IF_ERROR(PaimonBucketPruner::AllowedBuckets(table_obj, bucket_key_field_index,
        num_buckets, values_thrift, &filter_buckets));
    if (!have_intersection) {
      *allowed_buckets = std::move(filter_buckets);
      have_intersection = true;
    } else {
      for (auto it = allowed_buckets->begin(); it != allowed_buckets->end();) {
        if (filter_buckets.count(*it) == 0) {
          it = allowed_buckets->erase(it);
        } else {
          ++it;
        }
      }
    }
  }
  return Status::OK();
}

bool PaimonScanNode::PartitionPassesRuntimeFilters(
    const TPaimonSplit& split, MemPool* pool) {
  if (filter_ctxs_.empty()) return true;
  if (FilterContext::CheckForAlwaysFalse(FilterStats::SPLITS_KEY, filter_ctxs_)) {
    return false;
  }
  bool need_partition_values = false;
  for (const FilterContext& ctx : filter_ctxs_) {
    if (ctx.filter->IsBoundByPartitionColumn(id_)) {
      need_partition_values = true;
      break;
    }
  }
  if (!need_partition_values) return true;
  if (!split.__isset.partition_values || split.partition_values.empty()) return true;

  const TableDescriptor* table_desc = tuple_desc_->table_desc();
  const int num_clustering_cols = table_desc->num_clustering_cols();
  if (static_cast<int>(split.partition_values.size()) < num_clustering_cols) return true;

  uint8_t* tuple_mem = pool->Allocate(tuple_desc_->byte_size());
  Tuple* template_tuple = reinterpret_cast<Tuple*>(tuple_mem);
  Tuple::ClearNullBits(
      template_tuple, tuple_desc_->null_bytes_offset(), tuple_desc_->num_null_bytes());

  for (const SlotDescriptor* slot_desc : tuple_desc_->slots()) {
    if (!table_desc->IsClusteringCol(slot_desc)) continue;
    const int col_pos = slot_desc->col_path()[0];
    if (col_pos < 0 || col_pos >= num_clustering_cols) continue;
    Status status = WritePartitionColumnSlot(
        template_tuple, slot_desc, split.partition_values[col_pos], pool);
    if (!status.ok()) return true;
  }

  TupleRow* tuple_row = reinterpret_cast<TupleRow*>(&template_tuple);
  for (const FilterContext& ctx : filter_ctxs_) {
    if (!ctx.filter->IsBoundByPartitionColumn(id_)) continue;
    bool has_filter = ctx.filter->HasFilter();
    bool passed_filter = !has_filter || ctx.Eval(tuple_row);
    ctx.stats->IncrCounters(FilterStats::SPLITS_KEY, 1, has_filter, !passed_filter);
    if (!passed_filter) {
      pool->Clear();
      return false;
    }
  }
  pool->Clear();
  return true;
}

bool PaimonScanNode::BucketPassesRuntimeFilters(int32_t bucket_id) const {
  if (!bucket_prune_active_) return true;
  return allowed_buckets_.count(bucket_id) > 0;
}

Status PaimonScanNode::PruneSurvivingScanRanges(RuntimeState* state) {
  surviving_scan_ranges_.clear();
  if (scan_range_params_ == nullptr || scan_range_params_->empty()) {
    splits_empty_ = true;
    return Status::OK();
  }

  RETURN_IF_ERROR(ComputeAllowedBuckets(&allowed_buckets_, &bucket_prune_active_));

  MemPool prune_pool(mem_tracker());
  Status status = Status::OK();
  int64_t skipped = 0;
  for (const ScanRangeParamsPB& params : *scan_range_params_) {
    DCHECK(params.scan_range().has_paimon_split());
    TPaimonSplit t_split;
    status = ParsePaimonSplit(params.scan_range().paimon_split(), &t_split);
    if (!status.ok()) break;

    if (!PartitionPassesRuntimeFilters(t_split, &prune_pool)) {
      ++skipped;
      continue;
    }
    if (t_split.__isset.bucket_id && bucket_prune_active_
        && !BucketPassesRuntimeFilters(t_split.bucket_id)) {
      for (const FilterContext& ctx : filter_ctxs_) {
        if (!ctx.filter->IsBoundByPaimonBucketKeys(id_)) continue;
        if (!ctx.filter->HasFilter() || ctx.filter->AlwaysTrue()) continue;
        bool has_filter = ctx.filter->HasFilter();
        ctx.stats->IncrCounters(FilterStats::SPLITS_KEY, 1, has_filter, true);
      }
      ++skipped;
      continue;
    }
    surviving_scan_ranges_.push_back(&params);
  }

  COUNTER_ADD(splits_skipped_by_rf_counter_, skipped);
  splits_empty_ = surviving_scan_ranges_.empty();
  // MemPool requires FreeAll() before destruction.
  prune_pool.FreeAll();
  return status;
}

Status PaimonScanNode::WriteMinMaxSlot(
    Tuple* tuple, const SlotDescriptor* slot_desc, const TColumnValue& value) {
  DCHECK(tuple != nullptr);
  DCHECK(slot_desc != nullptr);
  const ColumnType& type = slot_desc->type();
  const bool is_null = !isOneFieldSet(value);
  if (is_null) {
    tuple->SetNull(slot_desc->null_indicator_offset());
    return Status::OK();
  }
  tuple->SetNotNull(slot_desc->null_indicator_offset());
  void* slot = tuple->GetSlot(slot_desc->tuple_offset());
  switch (type.type) {
    case TYPE_BOOLEAN:
      *reinterpret_cast<bool*>(slot) = value.bool_val;
      break;
    case TYPE_TINYINT:
      *reinterpret_cast<int8_t*>(slot) = value.byte_val;
      break;
    case TYPE_SMALLINT:
      *reinterpret_cast<int16_t*>(slot) = value.short_val;
      break;
    case TYPE_INT:
      *reinterpret_cast<int32_t*>(slot) = value.int_val;
      break;
    case TYPE_BIGINT:
      *reinterpret_cast<int64_t*>(slot) = value.long_val;
      break;
    case TYPE_FLOAT:
      *reinterpret_cast<float*>(slot) = static_cast<float>(value.double_val);
      break;
    case TYPE_DOUBLE:
      *reinterpret_cast<double*>(slot) = value.double_val;
      break;
    case TYPE_DATE:
      *reinterpret_cast<DateValue*>(slot) = DateValue(value.date_val);
      break;
    default:
      return Status(strings::Substitute(
          "Unsupported Paimon MIN/MAX slot type $0", type.DebugString()));
  }
  return Status::OK();
}

Status PaimonScanNode::GetNextWithStatsAggOptimization(
    RuntimeState* state, RowBatch* row_batch, bool* eos) {
  DCHECK(optimize_stats_agg());
  *eos = true;
  if (count_star_done_ || ReachedLimit()) return Status::OK();

  int64_t row_count = 0;
  if (optimize_count_star()) {
    SCOPED_TIMER(paimon_api_scan_timer_);
    if (count_star_metadata()) {
      RETURN_IF_ERROR(SumMergedRowCountsFromRanges(&row_count));
    } else if (splits_empty_) {
      // No ranges on this instance; contribute 0 to sum_init_zero.
      row_count = 0;
    } else {
      DCHECK(scanner_ != nullptr);
      RETURN_IF_ERROR(scanner_->CountRows(state, &row_count));
    }
    COUNTER_SET(count_star_rows_counter_, row_count);
  }
  COUNTER_ADD(rows_read_counter(), 1);

  int64_t tuple_buffer_size;
  uint8_t* tuple_buffer;
  int capacity = 1;
  SCOPED_TIMER(materialize_tuple_timer());
  RETURN_IF_ERROR(row_batch->ResizeAndAllocateTupleBuffer(state,
      row_batch->tuple_data_pool(), row_batch->row_desc()->GetRowSize(), &capacity,
      &tuple_buffer_size, &tuple_buffer));
  Tuple* tuple = reinterpret_cast<Tuple*>(tuple_buffer);
  Tuple::ClearNullBits(tuple, tuple_desc_->null_bytes_offset(),
      tuple_desc_->num_null_bytes());
  if (optimize_count_star()) {
    *tuple->GetBigIntSlot(count_star_slot_offset_) = row_count;
  }
  for (size_t i = 0; i < minmax_slot_offsets_.size(); ++i) {
    const SlotDescriptor* slot_desc = nullptr;
    for (const SlotDescriptor* sd : tuple_desc_->slots()) {
      if (sd->tuple_offset() == minmax_slot_offsets_[i]) {
        slot_desc = sd;
        break;
      }
    }
    if (slot_desc == nullptr) {
      return Status(strings::Substitute(
          "Missing slot descriptor for Paimon MIN/MAX offset $0",
          minmax_slot_offsets_[i]));
    }
    RETURN_IF_ERROR(WriteMinMaxSlot(tuple, slot_desc, minmax_values_[i]));
  }
  TupleRow* dst_row = row_batch->GetRow(row_batch->AddRow());
  dst_row->SetTuple(0, tuple);
  row_batch->CommitLastRow();
  IncrementNumRowsReturned(1);
  count_star_done_ = true;
  return Status::OK();
}

// Arrow record batches are converted to row batch in two steps:
//   1. Arrow record batches are converted into scratch_batch_ (FillScratchBatch())
//   2. Rows are added to row_batch from scratch_batch_ (TransferToRowBatch())
// If at either point unconverted rows remain, they will be converted in the following
// GetNext call.
Status PaimonScanNode::GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedGetNextEventAdder ea(this, eos);
  RETURN_IF_ERROR(ExecDebugAction(TExecNodePhase::GETNEXT, state));
  RETURN_IF_CANCELLED(state);
  RETURN_IF_ERROR(QueryMaintenance(state));

  if (ReachedLimit()) {
    *eos = true;
    return Status::OK();
  }
  if (optimize_stats_agg()) {
    // count(*)-only with no ranges: rely on sum_init_zero (no row).
    // MIN/MAX metadata: every fragment emits the global values (merge is idempotent).
    if (splits_empty_ && !optimize_minmax()) {
      *eos = true;
      return Status::OK();
    }
    return GetNextWithStatsAggOptimization(state, row_batch, eos);
  }
  if (splits_empty_) {
    *eos = true;
    return Status::OK();
  }
  *eos = false;

  SCOPED_TIMER(materialize_tuple_timer());
  while (!ReachedLimit() && !row_batch->AtCapacity()) {
    /// Break the loop if is canceled, or maintainance is needed.
    if (state->is_cancelled() || !QueryMaintenance(state).ok()) break;

    // If no remaining rows in scratch_batch_, convert the next arrow rows first.
    // Otherwise, handle remaining rows first.
    if (scratch_batch_->AtEnd()) {
      RETURN_IF_ERROR(FillScratchBatch(state, eos));
      if (*eos) {
        UpdateFilterStats();
        return Status::OK();
      }
    }
    RETURN_IF_ERROR(TransferToRowBatch(row_batch));
  }

  UpdateFilterStats();
  *eos = ReachedLimit();
  return Status::OK();
}

bool PaimonScanNode::EvalRuntimeFilters(TupleRow* row) {
  for (int i = 0; i < filter_ctxs_.size(); ++i) {
    const FilterContext& ctx = filter_ctxs_[i];
    if (!ctx.filter->HasFilter() || ctx.filter->AlwaysTrue()) continue;
    ++filter_rows_considered_[i];
    if (!ctx.Eval(row)) {
      ++filter_rows_rejected_[i];
      return false;
    }
  }
  return true;
}

void PaimonScanNode::UpdateFilterStats() {
  for (int i = 0; i < filter_ctxs_.size(); ++i) {
    if (filter_rows_considered_[i] == 0) continue;
    filter_ctxs_[i].stats->IncrCounters(FilterStats::ROWS_KEY,
        filter_rows_considered_[i], filter_rows_considered_[i],
        filter_rows_rejected_[i]);
    filter_rows_considered_[i] = 0;
    filter_rows_rejected_[i] = 0;
  }
}

void PaimonScanNode::Close(RuntimeState* state) {
  if (is_closed()) return;
  /// Eagerly release arrow batch before closing the scanner, in case of
  /// mem leak. Leak was observed when query was canceled.
  paimon_arrow_record_batch_holder_.reset();
  /// 'scanner_' is only created in Open(), and only if there are splits. Close()
  /// is also called if Prepare() or Open() failed before that, or Open() was not called.
  if (scanner_ != nullptr) scanner_->Close(state);
  if (scratch_batch_ != nullptr) {
    scratch_batch_->ReleaseResources(nullptr);
  }
  ScanNode::Close(state);
}


} // namespace impala

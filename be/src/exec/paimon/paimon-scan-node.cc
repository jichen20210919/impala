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
#include "exec/arrow-converter.h"
#include "exec/exec-node-util.h"
#include "exec/exec-node.inline.h"
#include "exec/filter-context.h"
#include "exec/paimon/paimon-native-util.h"
#include "exec/paimon/paimon-scanner-factory.h"
#include "exec/paimon/paimon-scan-plan-node.h"
#include "exec/scratch-tuple-batch.h"
#include "gen-cpp/control_service.pb.h"
#include "gen-cpp/PaimonObjects_types.h"
#include "runtime/date-value.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-filter.inline.h"
#include "gutil/strings/substitute.h"
#include "runtime/runtime-state.h"
#include "runtime/string-value.inline.h"
#include "runtime/tuple-row.h"
#include "service/hs2-util.h"
#include "util/runtime-profile-counters.h"

#include <arrow/array.h>
#include <arrow/c/bridge.h>
#include <boost/algorithm/string/predicate.hpp>
#include <glog/logging.h>

#include "common/names.h"

namespace impala {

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
  }
  filter_rows_considered_.resize(filter_ctxs_.size());
  filter_rows_rejected_.resize(filter_ctxs_.size());

  // Stats-agg metadata (count metadata and/or min/max) does not need Arrow conversion.
  // CountReader still needs a scanner but not scratch batches.
  if (!optimize_stats_agg()) {
    scratch_batch_.reset(
        new ScratchTupleBatch(*tuple_desc_, state->batch_size(), mem_tracker()));
    arrow_converter_.reset(new ArrowToTupleConverter(tuple_desc_));
    RETURN_IF_ERROR(arrow_converter_->Init(state));
  }
  return Status::OK();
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

  RETURN_IF_ERROR(arrow_converter_->Convert(*paimon_arrow_record_batch_holder_,
      arrow_batch_row_idx_, end_row_idx, scratch_batch_->tuple_mem,
      &scratch_batch_->aux_mem_pool));
  if (row_kind_array_ != nullptr) {
    RETURN_IF_ERROR(
        WriteRowKindSlots(arrow_batch_row_idx_, num_rows, scratch_batch_->tuple_mem));
  }

  arrow_batch_row_idx_ = end_row_idx;
  scratch_batch_->num_tuples = num_rows;
  COUNTER_ADD(rows_read_counter(), num_rows);
  return Status::OK();
}

void PaimonScanNode::TransferToRowBatch(RowBatch* row_batch) {
  int num_rows_added = 0;
  while (!scratch_batch_->AtEnd()) {
    int row_batch_row_idx = row_batch->num_rows() + num_rows_added;

    if (ReachedLimit() || row_batch_row_idx >= row_batch->capacity()) break;

    Tuple* tuple = scratch_batch_->GetTuple(scratch_batch_->tuple_idx);
    scratch_batch_->tuple_idx++;

    TupleRow* tuple_row = row_batch->GetRow(row_batch_row_idx);
    tuple_row->SetTuple(0, tuple);

    if (EvalRuntimeFilters(tuple_row)
        && ExecNode::EvalConjuncts(
            conjunct_evals().data(), conjunct_evals().size(), tuple_row)) {
      IncrementNumRowsReturned(1);
      num_rows_added++;
    }
  }

  scratch_batch_->FinalizeTupleTransfer(row_batch, num_rows_added);
  row_batch->CommitRows(num_rows_added);
}

Status PaimonScanNode::SumMergedRowCountsFromRanges(int64_t* row_count) {
  DCHECK(row_count != nullptr);
  DCHECK(count_star_metadata());
  *row_count = 0;
  if (splits_empty_ || scan_range_params_ == nullptr) return Status::OK();
  for (const ScanRangeParamsPB& params : *scan_range_params_) {
    DCHECK(params.scan_range().has_paimon_split());
    TPaimonSplit t_split;
    RETURN_IF_ERROR(ParsePaimonSplit(params.scan_range().paimon_split(), &t_split));
    if (!t_split.__isset.merged_row_count) {
      return Status(strings::Substitute(
          "Missing merged_row_count on Paimon split for metadata count(*) of $0",
          table_name_));
    }
    *row_count += t_split.merged_row_count;
  }
  return Status::OK();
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
    TransferToRowBatch(row_batch);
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

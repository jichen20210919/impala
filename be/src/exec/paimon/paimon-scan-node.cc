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
#include "exec/paimon/paimon-scanner-base.h"
#include "exec/paimon/paimon-scanner-factory.h"
#include "exec/paimon/paimon-scan-plan-node.h"
#include "exec/scratch-tuple-batch.h"
#include "gen-cpp/CatalogObjects_types.h"
#include "gen-cpp/PaimonObjects_types.h"
#include "gutil/strings/substitute.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-filter.inline.h"
#include "runtime/runtime-state.h"
#include "runtime/string-value.h"
#include "runtime/tuple.h"
#include "runtime/tuple-row.h"
#include "util/runtime-profile-counters.h"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <boost/algorithm/string/predicate.hpp>
#include <glog/logging.h>

#include "common/names.h"

using namespace impala;
using strings::Substitute;

/// Name of the row kind column that paimon-cpp batch readers prepend to every batch.
static const char* VALUE_KIND_COLUMN = "_VALUE_KIND";

/// Values of ROW__KIND, indexed by the Paimon row kind byte value.
constexpr int NUM_ROW_KINDS = 4;
static const char* ROW_KIND_NAMES[NUM_ROW_KINDS] = {"+I", "-U", "+U", "-D"};

/// Paimon readers export empty nested arrays of offset based types (lists, maps and
/// strings), e.g. the items of a batch of NULL ARRAY<ARRAY<INT>> values, without an
/// offsets buffer, which arrow::ImportRecordBatch() rejects. Points the missing
/// offsets buffers of such arrays to a single zero offset.
static void FillMissingOffsets(const ArrowSchema* schema, ArrowArray* array) {
  static const int64_t ZERO_OFFSET = 0;
  const string format(schema->format);
  const bool has_offsets = format == "+l" || format == "+L" || format == "+m"
      || format == "u" || format == "U" || format == "z" || format == "Z";
  if (has_offsets && array->length == 0 && array->offset == 0
      && array->n_buffers >= 2 && array->buffers[1] == nullptr) {
    array->buffers[1] = &ZERO_OFFSET;
  }
  for (int64_t i = 0; i < array->n_children && i < schema->n_children; ++i) {
    FillMissingOffsets(schema->children[i], array->children[i]);
  }
}

PaimonScanNode::PaimonScanNode(
    ObjectPool* pool, const PaimonScanPlanNode& pnode, const DescriptorTbl& descs)
  : ScanNode(pool, pnode, descs),
    tuple_id_(pnode.tnode_->paimon_table_scan_node.tuple_id),
    scan_node_(pnode.tnode_->paimon_table_scan_node),
    table_name_(pnode.tnode_->paimon_table_scan_node.table_name),
    splits_empty_(false) {}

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

  scratch_batch_.reset(
      new ScratchTupleBatch(*tuple_desc_, state->batch_size(), mem_tracker()));
  arrow_converter_.reset(new ArrowToTupleConverter(tuple_desc_));
  RETURN_IF_ERROR(arrow_converter_->Init(state));
  return Status::OK();
}

Status PaimonScanNode::Open(RuntimeState* state) {
  SCOPED_TIMER(scan_open_timer_);
  RETURN_IF_ERROR(ScanNode::Open(state));
  if (splits_empty_) return Status::OK();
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
  row_kind_array_.reset();
  if (row_count > 0) {
    FillMissingOffsets(schema, array);
    auto import_result = arrow::ImportRecordBatch(array, schema);
    /// since the result type is arrow::Status, need to check status manually
    /// without using macro RETURN_IF_ERROR
    if (!import_result.ok()) {
      return Status(import_result.status().message());
    }
    paimon_arrow_record_batch_holder_ = import_result.ValueUnsafe();
    // paimon-cpp prepends a row kind column to every batch. Keep it only for ROW__KIND
    // slots, then strip it so ArrowToTupleConverter sees only table columns.
    if (paimon_arrow_record_batch_holder_->num_columns() > 0
        && boost::iequals(
            paimon_arrow_record_batch_holder_->column_name(0), VALUE_KIND_COLUMN)) {
      if (scanner_->read_row_kind()) {
        if (paimon_arrow_record_batch_holder_->column(0)->type_id()
            != arrow::Type::INT8) {
          return Status(Substitute(
              "Paimon batch for table $0 should start with an INT8 row kind column "
              "'$1', got Arrow type $2",
              table_name_, VALUE_KIND_COLUMN,
              paimon_arrow_record_batch_holder_->column(0)->type()->ToString()));
        }
        row_kind_array_ = paimon_arrow_record_batch_holder_->column(0);
      }
      auto remove_result = paimon_arrow_record_batch_holder_->RemoveColumn(0);
      if (!remove_result.ok()) return Status(remove_result.status().message());
      paimon_arrow_record_batch_holder_ = remove_result.ValueUnsafe();
    } else if (scanner_->read_row_kind()) {
      return Status(Substitute(
          "Paimon batch for table $0 should start with an INT8 row kind column '$1'",
          table_name_, VALUE_KIND_COLUMN));
    }
    // With no materialized slots (e.g. count(*)) only the row count is used, and
    // paimon-cpp returns all columns for an empty projection. Nested slots share a
    // top-level column, so the batch width matches ArrowToTupleConverter::num_columns().
    // When only ROW__KIND is selected the native scanner may add one extra column that
    // must be removed before materialization.
    const int num_columns = paimon_arrow_record_batch_holder_->num_columns();
    if (scanner_->has_extra_column() && num_columns > 0) {
      auto remove_result =
          paimon_arrow_record_batch_holder_->RemoveColumn(num_columns - 1);
      if (!remove_result.ok()) return Status(remove_result.status().message());
      paimon_arrow_record_batch_holder_ = remove_result.ValueUnsafe();
    }
    if (arrow_converter_->num_columns() > 0
        && paimon_arrow_record_batch_holder_->num_columns()
            != arrow_converter_->num_columns()) {
      return Status(Substitute("Paimon batch for table $0 has $1 columns, expected $2",
          table_name_, paimon_arrow_record_batch_holder_->num_columns(),
          arrow_converter_->num_columns()));
    }
    DCHECK_EQ(row_count, paimon_arrow_record_batch_holder_->num_rows());
  } else {
    /// No more batches to fetch.
    paimon_arrow_record_batch_holder_ = nullptr;
  }

  *is_empty_batch = row_count == 0;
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

// Arrow record batches are converted to row batch in two steps:
//   1. Arrow record batches are converted into scratch_batch_
//   2. Rows are added to row_batch from scratch_batch_
// If at either point unconverted rows remain, they will be converted in the following
// GetNext call.
Status PaimonScanNode::GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedGetNextEventAdder ea(this, eos);
  RETURN_IF_ERROR(ExecDebugAction(TExecNodePhase::GETNEXT, state));
  RETURN_IF_CANCELLED(state);
  RETURN_IF_ERROR(QueryMaintenance(state));

  if (splits_empty_ || ReachedLimit()) {
    *eos = true;
    return Status::OK();
  }
  *eos = false;

  SCOPED_TIMER(materialize_tuple_timer());
  while (!ReachedLimit() && !row_batch->AtCapacity()) {
    /// Break the loop if is canceled, or maintainance is needed.
    if (state->is_cancelled() || !QueryMaintenance(state).ok()) break;

    // If no remaining rows in scratch_batch_, fetch a new batch from arrow.
    // Otherwise, handle remaining rows first.
    if (scratch_batch_->AtEnd()) {
      // Step 1: write values from arrow batch to scratch batch
      if (paimon_arrow_record_batch_holder_ == nullptr
          || arrow_batch_row_idx_ >= paimon_arrow_record_batch_holder_->num_rows()) {
        bool is_empty_batch;
        RETURN_IF_ERROR(GetNextBatch(state, &is_empty_batch));
        if (is_empty_batch) {
          *eos = true;
          UpdateFilterStats();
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
        RETURN_IF_ERROR(WriteRowKindSlots(
            arrow_batch_row_idx_, num_rows, scratch_batch_->tuple_mem));
      }

      arrow_batch_row_idx_ = end_row_idx;
      scratch_batch_->num_tuples = num_rows;
      COUNTER_ADD(rows_read_counter(), num_rows);
    }

    // Step 2: add rows from scratch batch to tuple row
    int num_rows_added = 0;
    while (!scratch_batch_->AtEnd()) {
      int row_batch_row_idx = row_batch->num_rows() + num_rows_added;

      if (ReachedLimit() || row_batch_row_idx >= row_batch->capacity()) break;

      Tuple* tuple = scratch_batch_->GetTuple(scratch_batch_->tuple_idx);
      scratch_batch_->tuple_idx++;

      TupleRow* tuple_row = row_batch->GetRow(row_batch_row_idx);
      tuple_row->SetTuple(0, tuple);

      if (EvalRuntimeFilters(tuple_row)
          && ExecNode::EvalConjuncts(conjunct_evals().data(), conjunct_evals().size(),
              tuple_row)) {
        IncrementNumRowsReturned(1);
        num_rows_added++;
      }
    }

    scratch_batch_->FinalizeTupleTransfer(row_batch, num_rows_added);
    row_batch->CommitRows(num_rows_added);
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
  row_kind_array_.reset();
  /// 'scanner_' is only created in Open(), and only if there are splits. Close()
  /// is also called if Prepare() or Open() failed before that, or Open() was not called.
  if (scanner_ != nullptr) scanner_->Close(state);
  if (scratch_batch_ != nullptr) {
    scratch_batch_->ReleaseResources(nullptr);
  }
  ScanNode::Close(state);
}

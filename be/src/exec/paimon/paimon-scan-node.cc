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
#include "exec/exec-node-util.h"
#include "exec/exec-node.inline.h"
#include "exec/filter-context.h"
#include "exec/paimon/paimon-arrow-batch-reader.h"
#include "exec/paimon/paimon-scanner-factory.h"
#include "exec/paimon/paimon-scan-plan-node.h"
#include "gen-cpp/PaimonObjects_types.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-filter.inline.h"
#include "runtime/runtime-state.h"
#include "runtime/tuple-row.h"
#include "util/runtime-profile-counters.h"

#include <arrow/c/bridge.h>
#include <glog/logging.h>

#include "common/names.h"

namespace impala {

PaimonScanNode::PaimonScanNode(
    ObjectPool* pool, const PaimonScanPlanNode& pnode, const DescriptorTbl& descs)
  : ScanNode(pool, pnode, descs),
    tuple_id_(pnode.tnode_->paimon_table_scan_node.tuple_id),
    scan_node_(pnode.tnode_->paimon_table_scan_node),
    table_name_(pnode.tnode_->paimon_table_scan_node.table_name),
    splits_empty_(false),
    arrow_record_batch_row_count_(0),
    arrow_record_batch_row_index_(0) {}

PaimonScanNode::~PaimonScanNode() = default;

Status PaimonScanNode::Prepare(RuntimeState* state) {
  RETURN_IF_ERROR(ScanNode::Prepare(state));
  DCHECK(scan_range_params_ != NULL)
      << "Must call SetScanRanges() before calling Prepare()";

  scan_open_timer_ = ADD_TIMER(runtime_profile(), "ScanOpenTime");
  paimon_api_scan_timer_ = ADD_TIMER(runtime_profile(), "PaimonApiScanTime");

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
  batch_reader_.reset(new PaimonArrowBatchReader(tuple_desc_, state->local_time_zone()));
  SCOPED_TIMER(paimon_api_scan_timer_);
  RETURN_IF_ERROR(scanner_->ScanTable(state));
  return Status::OK();
}

Status PaimonScanNode::GetNextBatchIfNeeded(RuntimeState* state, bool* has_rows) {
  DCHECK(has_rows != nullptr);
  if (paimon_arrow_record_batch_holder_ == nullptr
      || arrow_record_batch_row_index_ >= arrow_record_batch_row_count_) {
    SCOPED_TIMER(paimon_api_scan_timer_);
    struct ArrowArray* array;
    struct ArrowSchema* schema;
    long row_count;
    // JNI scanner tracks off-heap usage inside GetNextBatchDirect().
    RETURN_IF_ERROR(scanner_->GetNextBatchDirect(
        state, &array, &schema, &row_count, scanner_->GetNextBatchArg(state)));

    if (row_count > 0) {
      auto import_result = arrow::ImportRecordBatch(array, schema);
      if (!import_result.ok()) {
        return Status(import_result.status().message());
      }
      paimon_arrow_record_batch_holder_ = import_result.ValueUnsafe();
      RETURN_IF_ERROR(scanner_->NormalizeBatch(&paimon_arrow_record_batch_holder_));
      Status status = batch_reader_->ValidateBatch(*paimon_arrow_record_batch_holder_);
      if (!status.ok()) {
        status.AddDetail("Error reading Paimon table " + table_name_);
        return status;
      }
      arrow_record_batch_row_count_ = paimon_arrow_record_batch_holder_->num_rows();
      arrow_record_batch_row_index_ = 0;
    } else {
      paimon_arrow_record_batch_holder_ = nullptr;
      arrow_record_batch_row_count_ = 0;
      arrow_record_batch_row_index_ = 0;
    }
  }

  *has_rows = arrow_record_batch_row_count_ > 0
      && arrow_record_batch_row_index_ < arrow_record_batch_row_count_;
  return Status::OK();
}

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

  uint8_t* tuple_buffer;
  int64_t tuple_buffer_size;
  RETURN_IF_ERROR(
      row_batch->ResizeAndAllocateTupleBuffer(state, &tuple_buffer_size, &tuple_buffer));
  const int tuple_size = tuple_desc_->byte_size();

  SCOPED_TIMER(materialize_tuple_timer());
  while (!ReachedLimit() && !row_batch->AtCapacity()) {
    RETURN_IF_CANCELLED(state);
    bool has_rows;
    RETURN_IF_ERROR(GetNextBatchIfNeeded(state, &has_rows));
    if (!has_rows) {
      *eos = true;
      break;
    }
    DCHECK(paimon_arrow_record_batch_holder_ != nullptr);
    // Committed rows use the tuples at the front of the buffer, so the next slice is
    // materialized right after them, reusing the tuples of rejected rows.
    int num_rows = std::min<int64_t>(row_batch->capacity() - row_batch->num_rows(),
        arrow_record_batch_row_count_ - arrow_record_batch_row_index_);
    uint8_t* slice_mem = tuple_buffer + row_batch->num_rows() * tuple_size;
    memset(slice_mem, 0, num_rows * tuple_size);
    RETURN_IF_ERROR(batch_reader_->Materialize(*paimon_arrow_record_batch_holder_,
        arrow_record_batch_row_index_, num_rows, slice_mem,
        row_batch->tuple_data_pool()));
    COUNTER_ADD(rows_read_counter(), num_rows);
    int num_processed = FilterAndCommitRows(slice_mem, num_rows, tuple_buffer, row_batch);
    arrow_record_batch_row_index_ += num_processed;
  }
  UpdateFilterStats();
  if (ReachedLimit()) *eos = true;
  return Status::OK();
}

int PaimonScanNode::FilterAndCommitRows(
    uint8_t* slice_mem, int num_rows, uint8_t* tuple_buffer, RowBatch* row_batch) {
  const int tuple_size = tuple_desc_->byte_size();
  ScalarExprEvaluator* const* evals = conjunct_evals().data();
  const int num_evals = conjunct_evals().size();
  int i = 0;
  while (i < num_rows && !ReachedLimit()) {
    Tuple* tuple = reinterpret_cast<Tuple*>(slice_mem + i * tuple_size);
    ++i;
    TupleRow* row = row_batch->GetRow(row_batch->AddRow());
    row->SetTuple(0, tuple);
    if (!EvalRuntimeFilters(row) || !EvalConjuncts(evals, num_evals, row)) continue;
    uint8_t* dst = tuple_buffer + row_batch->num_rows() * tuple_size;
    if (dst != reinterpret_cast<uint8_t*>(tuple)) {
      memcpy(dst, tuple, tuple_size);
      row->SetTuple(0, reinterpret_cast<Tuple*>(dst));
    }
    row_batch->CommitLastRow();
    IncrementNumRowsReturned(1);
  }
  return i;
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
  /// Release the Arrow batch before closing the scanner, otherwise memory owned by
  /// the scanner may leak when the query is cancelled.
  paimon_arrow_record_batch_holder_.reset();
  arrow_record_batch_row_index_ = 0;
  arrow_record_batch_row_count_ = 0;
  if (scanner_ != nullptr) scanner_->Close(state);
  ScanNode::Close(state);
}

} // namespace impala

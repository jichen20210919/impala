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

#include "exec/paimon/paimon-mor-merger.h"

#include <gutil/strings/substitute.h>

#include "exec/paimon/paimon-dedup-merge-function.h"

#include "common/names.h"

namespace impala {

PaimonMorMerger::PaimonMorMerger(unique_ptr<PaimonMergeFunction> merge_fn)
  : merge_fn_(merge_fn != nullptr ? std::move(merge_fn) :
        unique_ptr<PaimonMergeFunction>(new PaimonDedupMergeFunction())) {}

namespace {

template <typename T, typename Container, typename Compare>
T MovePriorityQueueTop(std::priority_queue<T, Container, Compare>* q) {
  DCHECK(q != nullptr);
  DCHECK(!q->empty());
  T out = std::move(const_cast<T&>(q->top()));
  q->pop();
  return out;
}

Status CheckNonDecreasing(const PaimonKeyValue& prev, const PaimonKeyValue& next,
    const PaimonKeyComparator& cmp, const string& path) {
  if (cmp.Compare(prev, next) > 0) {
    return Status(Substitute(
        "Paimon ordered run '$0' is not sorted by primary key", path));
  }
  return Status::OK();
}

} // namespace

Status PaimonMorMerger::Init(vector<unique_ptr<PaimonRunReader>> readers) {
  readers_ = std::move(readers);
  batches_.resize(readers_.size());
  batch_pos_.assign(readers_.size(), 0);
  reader_eos_.assign(readers_.size(), false);
  last_kv_.resize(readers_.size());
  has_last_kv_.assign(readers_.size(), false);
  single_run_ = readers_.size() <= 1;
  if (!single_run_) {
    for (size_t i = 0; i < readers_.size(); ++i) {
      RETURN_IF_ERROR(AdvanceHeap(i));
    }
  }
  inited_ = true;
  return Status::OK();
}

Status PaimonMorMerger::ValidateBatchOrder(size_t reader_idx) {
  DCHECK_LT(reader_idx, readers_.size());
  const vector<PaimonKeyValue>& rows = batches_[reader_idx].rows;
  if (rows.empty()) return Status::OK();
  const string& path = readers_[reader_idx]->metadata().path;
  if (has_last_kv_[reader_idx]) {
    RETURN_IF_ERROR(
        CheckNonDecreasing(last_kv_[reader_idx], rows.front(), cmp_, path));
  }
  for (size_t i = 1; i < rows.size(); ++i) {
    RETURN_IF_ERROR(CheckNonDecreasing(rows[i - 1], rows[i], cmp_, path));
  }
  last_kv_[reader_idx].key_fields = rows.back().key_fields;
  last_kv_[reader_idx].sequence = rows.back().sequence;
  last_kv_[reader_idx].value_kind = rows.back().value_kind;
  has_last_kv_[reader_idx] = true;
  return Status::OK();
}

Status PaimonMorMerger::Refill(size_t reader_idx) {
  DCHECK_LT(reader_idx, readers_.size());
  batches_[reader_idx].Clear();
  batch_pos_[reader_idx] = 0;
  if (reader_eos_[reader_idx]) return Status::OK();
  bool eos = false;
  RETURN_IF_ERROR(readers_[reader_idx]->Next(&batches_[reader_idx], &eos));
  RETURN_IF_ERROR(ValidateBatchOrder(reader_idx));
  if (batches_[reader_idx].rows.empty()) reader_eos_[reader_idx] = true;
  if (eos && batches_[reader_idx].rows.empty()) reader_eos_[reader_idx] = true;
  return Status::OK();
}

Status PaimonMorMerger::EnsureCurrent(size_t reader_idx) {
  while (batch_pos_[reader_idx] >= batches_[reader_idx].rows.size()) {
    if (reader_eos_[reader_idx]) return Status::OK();
    RETURN_IF_ERROR(Refill(reader_idx));
    if (batches_[reader_idx].rows.empty()) {
      reader_eos_[reader_idx] = true;
      return Status::OK();
    }
  }
  return Status::OK();
}

Status PaimonMorMerger::AdvanceHeap(size_t reader_idx) {
  while (true) {
    if (batch_pos_[reader_idx] < batches_[reader_idx].rows.size()) {
      HeapEntry e;
      e.kv = std::move(batches_[reader_idx].rows[batch_pos_[reader_idx]++]);
      e.reader_idx = reader_idx;
      heap_.push(std::move(e));
      return Status::OK();
    }
    RETURN_IF_ERROR(Refill(reader_idx));
    if (batches_[reader_idx].rows.empty()) {
      reader_eos_[reader_idx] = true;
      return Status::OK();
    }
  }
}

Status PaimonMorMerger::GetNext(PaimonKeyValue* out, bool* eos) {
  DCHECK(inited_);
  DCHECK(out != nullptr);
  DCHECK(eos != nullptr);
  if (single_run_) return GetNextSingleRun(out, eos);
  return GetNextMultiRun(out, eos);
}

Status PaimonMorMerger::GetNextSingleRun(PaimonKeyValue* out, bool* eos) {
  *eos = false;
  if (readers_.empty()) {
    *eos = true;
    return Status::OK();
  }
  constexpr size_t kIdx = 0;
  while (true) {
    RETURN_IF_ERROR(EnsureCurrent(kIdx));
    if (batch_pos_[kIdx] >= batches_[kIdx].rows.size()) {
      *eos = true;
      return Status::OK();
    }
    PaimonKeyValue first = std::move(batches_[kIdx].rows[batch_pos_[kIdx]++]);
    merge_fn_->Reset();
    merge_fn_->Add(first);
    while (true) {
      RETURN_IF_ERROR(EnsureCurrent(kIdx));
      if (batch_pos_[kIdx] >= batches_[kIdx].rows.size()) break;
      if (cmp_.CompareKeys(batches_[kIdx].rows[batch_pos_[kIdx]], first) != 0) break;
      PaimonKeyValue same = std::move(batches_[kIdx].rows[batch_pos_[kIdx]++]);
      merge_fn_->Add(same);
    }
    RETURN_IF_ERROR(merge_fn_->GetError());
    std::optional<PaimonKeyValue> result = merge_fn_->Result();
    if (!result.has_value()) continue;
    *out = std::move(*result);
    return Status::OK();
  }
}

Status PaimonMorMerger::GetNextMultiRun(PaimonKeyValue* out, bool* eos) {
  *eos = false;
  while (true) {
    if (heap_.empty()) {
      *eos = true;
      return Status::OK();
    }
    HeapEntry top = MovePriorityQueueTop(&heap_);
    merge_fn_->Reset();
    merge_fn_->Add(top.kv);
    RETURN_IF_ERROR(AdvanceHeap(top.reader_idx));
    while (!heap_.empty() && cmp_.CompareKeys(heap_.top().kv, top.kv) == 0) {
      HeapEntry same = MovePriorityQueueTop(&heap_);
      merge_fn_->Add(same.kv);
      RETURN_IF_ERROR(AdvanceHeap(same.reader_idx));
    }
    RETURN_IF_ERROR(merge_fn_->GetError());
    std::optional<PaimonKeyValue> result = merge_fn_->Result();
    if (!result.has_value()) continue;
    *out = std::move(*result);
    return Status::OK();
  }
}

void PaimonMorMerger::Close(RuntimeState* state) {
  for (unique_ptr<PaimonRunReader>& reader : readers_) {
    if (reader != nullptr) reader->Close(state);
  }
  readers_.clear();
  while (!heap_.empty()) heap_.pop();
}

} // namespace impala

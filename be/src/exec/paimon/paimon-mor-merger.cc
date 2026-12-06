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

#include "common/logging.h"
#include "exec/paimon/paimon-ordering-prep-run-reader.h"

#include "common/names.h"

namespace impala {

namespace {

/// priority_queue::top() is const; move the payload then pop.
template <typename T, typename Container, typename Compare>
T MovePriorityQueueTop(std::priority_queue<T, Container, Compare>* q) {
  DCHECK(q != nullptr);
  DCHECK(!q->empty());
  T out = std::move(const_cast<T&>(q->top()));
  q->pop();
  return out;
}

} // namespace

PaimonMorMerger::PaimonMorMerger(unique_ptr<PaimonMergeFunction> merge_fn)
  : merge_fn_(merge_fn != nullptr ? std::move(merge_fn) :
                make_unique<PaimonDedupMergeFunction>()) {}

Status PaimonMorMerger::Init(std::vector<std::unique_ptr<PaimonRunReader>> readers) {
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
  const char* path = readers_[reader_idx]->metadata().path.c_str();
  if (has_last_kv_[reader_idx]) {
    RETURN_IF_ERROR(
        CheckPaimonRunNonDecreasing(last_kv_[reader_idx], rows.front(), cmp_, path));
  }
  for (size_t i = 1; i < rows.size(); ++i) {
    RETURN_IF_ERROR(CheckPaimonRunNonDecreasing(rows[i - 1], rows[i], cmp_, path));
  }
  // Keep key/sequence/kind only — enough for the next cross-batch check.
  last_kv_[reader_idx].key = rows.back().key;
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
  if (eos && batches_[reader_idx].rows.empty()) {
    reader_eos_[reader_idx] = true;
  } else if (eos) {
    // Last non-empty batch; mark eos after it is drained in AdvanceHeap.
    reader_eos_[reader_idx] = false;
  }
  // When eos with rows, next Refill after drain will get empty+eos.
  return Status::OK();
}

Status PaimonMorMerger::EnsureCurrent(size_t reader_idx) {
  DCHECK_LT(reader_idx, readers_.size());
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
    // Need another batch from this reader.
    if (reader_eos_[reader_idx]
        && batch_pos_[reader_idx] >= batches_[reader_idx].rows.size()
        && batches_[reader_idx].rows.empty()) {
      return Status::OK();
    }
    // If we just drained a non-empty final batch, try one more Next.
    bool was_empty = batches_[reader_idx].rows.empty()
        && batch_pos_[reader_idx] == 0;
    RETURN_IF_ERROR(Refill(reader_idx));
    if (batches_[reader_idx].rows.empty()) {
      reader_eos_[reader_idx] = true;
      return Status::OK();
    }
    // Avoid infinite loop if Refill returned the same empty state.
    if (was_empty && batches_[reader_idx].rows.empty()) {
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
    // Take ownership of the first row of this key group.
    PaimonKeyValue first =
        std::move(batches_[kIdx].rows[batch_pos_[kIdx]++]);
    merge_fn_->Reset();
    merge_fn_->Add(first);

    while (true) {
      RETURN_IF_ERROR(EnsureCurrent(kIdx));
      if (batch_pos_[kIdx] >= batches_[kIdx].rows.size()) break;
      PaimonKeyValue& peek = batches_[kIdx].rows[batch_pos_[kIdx]];
      if (cmp_.CompareKeys(peek, first) != 0) break;
      PaimonKeyValue same = std::move(batches_[kIdx].rows[batch_pos_[kIdx]++]);
      merge_fn_->Add(same);
    }

    auto result = merge_fn_->Result();
    RETURN_IF_ERROR(merge_fn_->GetError());
    if (!result.has_value()) continue; // Logical delete — next key.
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
    auto result = merge_fn_->Result();
    RETURN_IF_ERROR(merge_fn_->GetError());
    if (!result.has_value()) continue; // Logical delete — next key.
    *out = std::move(*result);
    return Status::OK();
  }
}

void PaimonMorMerger::Close(RuntimeState* state) {
  for (auto& r : readers_) {
    if (r != nullptr) r->Close(state);
  }
  readers_.clear();
  while (!heap_.empty()) heap_.pop();
}

} // namespace impala

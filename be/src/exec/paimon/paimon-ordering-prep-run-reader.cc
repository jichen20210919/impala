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

#include "exec/paimon/paimon-ordering-prep-run-reader.h"

#include <algorithm>

#include <gutil/strings/substitute.h>

#include "common/logging.h"

#include "common/names.h"

namespace impala {

Status CheckPaimonRunNonDecreasing(const PaimonKeyValue& prev,
    const PaimonKeyValue& curr, const PaimonKeyComparator& cmp,
    const char* run_path) {
  if (cmp.Compare(prev, curr) <= 0) return Status::OK();
  return Status(Substitute(
      "Paimon NATIVE_MOR run '$0' is not ordered by (key, sequence, value_kind); "
      "ordering preparation / disk spill is required but not enabled for this path",
      run_path != nullptr ? run_path : ""));
}

PaimonOrderingPrepRunReader::PaimonOrderingPrepRunReader(
    unique_ptr<PaimonRunReader> child, int64_t max_bytes)
  : child_(std::move(child)),
    max_bytes_(max_bytes) {
  DCHECK(child_ != nullptr);
  meta_ = child_->metadata();
}

int64_t PaimonOrderingPrepRunReader::EstimateBytes(const PaimonKeyValue& kv) {
  return static_cast<int64_t>(kv.key.size() + kv.value.size() + kv.TupleByteSize())
      + static_cast<int64_t>(sizeof(PaimonKeyValue));
}

Status PaimonOrderingPrepRunReader::Open(RuntimeState* state) {
  DCHECK(!opened_);
  RETURN_IF_ERROR(child_->Open(state));
  rows_.clear();
  materialized_bytes_ = 0;
  did_sort_ = false;
  next_idx_ = 0;

  while (true) {
    PaimonKeyValueBatch batch;
    bool eos = false;
    RETURN_IF_ERROR(child_->Next(&batch, &eos));
    for (PaimonKeyValue& kv : batch.rows) {
      int64_t add = EstimateBytes(kv);
      if (max_bytes_ > 0 && materialized_bytes_ + add > max_bytes_) {
        child_->Close(state);
        return Status(Substitute(
            "Paimon NATIVE_MOR ordering preparation for '$0' would use at least $1 "
            "bytes (limit $2); disk spill for unordered-run prep is not enabled",
            meta_.path, materialized_bytes_ + add, max_bytes_));
      }
      materialized_bytes_ += add;
      rows_.push_back(std::move(kv));
    }
    if (eos) break;
  }
  child_->Close(state);

  // Detect whether a sort is required.
  for (size_t i = 1; i < rows_.size(); ++i) {
    if (cmp_.Compare(rows_[i - 1], rows_[i]) > 0) {
      did_sort_ = true;
      break;
    }
  }
  if (did_sort_) {
    std::sort(rows_.begin(), rows_.end(),
        [this](const PaimonKeyValue& a, const PaimonKeyValue& b) {
          return cmp_.Compare(a, b) < 0;
        });
  }
  opened_ = true;
  return Status::OK();
}

Status PaimonOrderingPrepRunReader::Next(PaimonKeyValueBatch* batch, bool* eos) {
  DCHECK(opened_);
  DCHECK(!closed_);
  DCHECK(batch != nullptr && eos != nullptr);
  batch->Clear();
  if (next_idx_ >= rows_.size()) {
    *eos = true;
    return Status::OK();
  }
  // One batch with remaining rows (tests use small runs).
  batch->rows.insert(batch->rows.end(),
      std::make_move_iterator(rows_.begin() + next_idx_),
      std::make_move_iterator(rows_.end()));
  next_idx_ = rows_.size();
  rows_.clear();
  *eos = true;
  return Status::OK();
}

void PaimonOrderingPrepRunReader::Close(RuntimeState* state) {
  if (closed_) return;
  closed_ = true;
  rows_.clear();
  if (child_ != nullptr) child_->Close(state);
}

} // namespace impala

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

#include "exec/paimon/paimon-concatenating-run-reader.h"

#include <algorithm>
#include <map>

#include <gutil/strings/substitute.h>

#include "common/logging.h"

#include "common/names.h"

namespace impala {

PaimonConcatenatingRunReader::PaimonConcatenatingRunReader(
    vector<unique_ptr<PaimonRunReader>> readers)
  : readers_(std::move(readers)) {
  DCHECK(!readers_.empty());
  meta_ = readers_.front()->metadata();
  // Path names the section; keep first child's level / format for diagnostics.
  if (readers_.size() > 1) {
    meta_.path = Substitute("$0[+$1]", meta_.path, readers_.size() - 1);
  }
}

Status PaimonConcatenatingRunReader::OpenCurrent() {
  DCHECK_LT(current_, readers_.size());
  return readers_[current_]->Open(state_);
}

Status PaimonConcatenatingRunReader::Open(RuntimeState* state) {
  DCHECK(!opened_);
  state_ = state;
  current_ = 0;
  opened_ = true;
  if (readers_.empty()) return Status::OK();
  return OpenCurrent();
}

Status PaimonConcatenatingRunReader::Next(
    PaimonKeyValueBatch* batch, bool* eos) {
  DCHECK(opened_);
  DCHECK(!closed_);
  DCHECK(batch != nullptr);
  DCHECK(eos != nullptr);
  batch->Clear();
  *eos = false;
  while (current_ < readers_.size()) {
    bool child_eos = false;
    RETURN_IF_ERROR(readers_[current_]->Next(batch, &child_eos));
    if (!batch->rows.empty()) {
      // Defer advancing until this child's rows are drained (next Next).
      if (child_eos) {
        // Child finished with a final non-empty batch; close after caller
        // consumes it by marking with an empty follow-up on the next call.
        // Leave child open until empty Next so Close order stays simple:
        // advance only when empty+eos.
      }
      *eos = false;
      return Status::OK();
    }
    if (!child_eos) {
      // Empty intermediate batch; ask the same child again.
      continue;
    }
    readers_[current_]->Close(state_);
    ++current_;
    if (current_ >= readers_.size()) break;
    RETURN_IF_ERROR(OpenCurrent());
  }
  *eos = true;
  return Status::OK();
}

void PaimonConcatenatingRunReader::Close(RuntimeState* state) {
  if (closed_) return;
  closed_ = true;
  for (size_t i = current_; i < readers_.size(); ++i) {
    if (readers_[i] != nullptr) readers_[i]->Close(state);
  }
}

int64_t GroupNonOverlappingSortedSections(
    vector<unique_ptr<PaimonRunReader>> file_readers,
    vector<unique_ptr<PaimonRunReader>>* out) {
  DCHECK(out != nullptr);
  out->clear();
  int64_t concatenated_files = 0;
  // level > 0: Paimon LSM non-overlapping sorted sections within a bucket.
  // level <= 0 / unknown: may overlap; keep as separate heap inputs.
  map<int32_t, vector<unique_ptr<PaimonRunReader>>> by_level;
  vector<unique_ptr<PaimonRunReader>> overlapping;
  for (unique_ptr<PaimonRunReader>& r : file_readers) {
    int32_t level = r->metadata().level;
    if (level > 0) {
      by_level[level].push_back(std::move(r));
    } else {
      overlapping.push_back(std::move(r));
    }
  }
  for (auto& entry : by_level) {
    vector<unique_ptr<PaimonRunReader>>& group = entry.second;
    std::sort(group.begin(), group.end(),
        [](const unique_ptr<PaimonRunReader>& a,
            const unique_ptr<PaimonRunReader>& b) {
          return a->metadata().file_index < b->metadata().file_index;
        });
    if (group.size() == 1) {
      out->push_back(std::move(group[0]));
    } else {
      concatenated_files += static_cast<int64_t>(group.size());
      out->push_back(
          make_unique<PaimonConcatenatingRunReader>(std::move(group)));
    }
  }
  for (unique_ptr<PaimonRunReader>& r : overlapping) {
    out->push_back(std::move(r));
  }
  return concatenated_files;
}

} // namespace impala

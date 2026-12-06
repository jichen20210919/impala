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

#include "exec/paimon/paimon-first-row-merge-function.h"

#include <queue>
#include <utility>

#include "exec/paimon/paimon-key-comparator.h"

#include "common/names.h"

namespace impala {

namespace {

bool IsRetract(int8_t kind) {
  return kind == PAIMON_KIND_UPDATE_BEFORE || kind == PAIMON_KIND_DELETE;
}

} // namespace

PaimonFirstRowMergeFunction::PaimonFirstRowMergeFunction(bool ignore_delete)
  : ignore_delete_(ignore_delete) {}

void PaimonFirstRowMergeFunction::Reset() {
  has_ = false;
  first_ = PaimonKeyValue();
  error_message_.clear();
}

void PaimonFirstRowMergeFunction::Add(const PaimonKeyValue& kv) {
  if (kv.physically_deleted) return;
  if (!error_message_.empty()) return;
  if (IsRetract(kv.value_kind)) {
    if (ignore_delete_) return;
    error_message_ =
        "Paimon first-row cannot accept delete/retract records without "
        "ignore-delete";
    return;
  }
  if (!has_) {
    first_ = kv;
    has_ = true;
  }
  // Later inserts/updates are ignored.
}

std::optional<PaimonKeyValue> PaimonFirstRowMergeFunction::Result() const {
  if (!error_message_.empty()) return std::nullopt;
  if (!has_) return std::nullopt;
  PaimonKeyValue out = first_;
  out.value_kind = PAIMON_KIND_INSERT;
  return out;
}

Status PaimonFirstRowMergeFunction::GetError() const {
  if (!error_message_.empty()) return Status(error_message_);
  return Status::OK();
}

std::vector<PaimonKeyValue> PaimonFirstRowMergeFunction::MergeSortedRunsForTest(
    const vector<vector<PaimonKeyValue>>& runs, bool ignore_delete) {
  struct Cursor {
    size_t run_idx;
    size_t pos;
  };
  struct HeapEntry {
    PaimonKeyValue kv;
    Cursor cursor;
  };
  PaimonKeyComparator cmp;
  auto greater = [&cmp](const HeapEntry& a, const HeapEntry& b) {
    return cmp.Compare(a.kv, b.kv) > 0;
  };
  std::priority_queue<HeapEntry, vector<HeapEntry>, decltype(greater)> heap(greater);
  for (size_t r = 0; r < runs.size(); ++r) {
    size_t pos = 0;
    while (pos < runs[r].size() && runs[r][pos].physically_deleted) ++pos;
    if (pos < runs[r].size()) {
      heap.push(HeapEntry{runs[r][pos], Cursor{r, pos}});
    }
  }
  vector<PaimonKeyValue> out;
  PaimonFirstRowMergeFunction merge(ignore_delete);
  while (!heap.empty()) {
    HeapEntry top = heap.top();
    heap.pop();
    const PaimonKeyValue& head = top.kv;
    merge.Reset();
    merge.Add(head);
    auto advance = [&](Cursor c) {
      size_t pos = c.pos + 1;
      while (pos < runs[c.run_idx].size()
          && runs[c.run_idx][pos].physically_deleted) {
        ++pos;
      }
      if (pos < runs[c.run_idx].size()) {
        heap.push(HeapEntry{runs[c.run_idx][pos], Cursor{c.run_idx, pos}});
      }
    };
    advance(top.cursor);
    while (!heap.empty() && cmp.CompareKeys(heap.top().kv, head) == 0) {
      HeapEntry same = heap.top();
      heap.pop();
      merge.Add(same.kv);
      advance(same.cursor);
    }
    auto result = merge.Result();
    if (result.has_value()) out.push_back(std::move(*result));
  }
  return out;
}

} // namespace impala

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

#include "exec/paimon/paimon-dedup-merge-function.h"

#include <queue>
#include <utility>

namespace impala {

void PaimonDedupMergeFunction::Reset() {
  has_ = false;
  current_ = PaimonKeyValue();
}

void PaimonDedupMergeFunction::Add(const PaimonKeyValue& kv) {
  // DV-before-merge: callers should skip physically_deleted; belt-and-suspenders.
  if (kv.physically_deleted) return;
  current_ = kv;
  has_ = true;
}

std::optional<PaimonKeyValue> PaimonDedupMergeFunction::Result() const {
  if (!has_) return std::nullopt;
  if (current_.value_kind == PAIMON_KIND_DELETE) return std::nullopt;
  return current_;
}

std::vector<PaimonKeyValue> PaimonDedupMergeFunction::MergeSortedRuns(
    const std::vector<std::vector<PaimonKeyValue>>& runs,
    const PaimonKeyComparator& cmp) {
  struct Cursor {
    size_t run_idx;
    size_t pos;
  };
  struct HeapEntry {
    PaimonKeyValue kv;
    Cursor cursor;
  };
  auto greater = [&cmp](const HeapEntry& a, const HeapEntry& b) {
    return cmp.Compare(a.kv, b.kv) > 0;
  };
  std::priority_queue<HeapEntry, std::vector<HeapEntry>, decltype(greater)> heap(
      greater);

  for (size_t r = 0; r < runs.size(); ++r) {
    size_t pos = 0;
    while (pos < runs[r].size() && runs[r][pos].physically_deleted) ++pos;
    if (pos < runs[r].size()) {
      heap.push(HeapEntry{runs[r][pos], Cursor{r, pos}});
    }
  }

  std::vector<PaimonKeyValue> out;
  PaimonDedupMergeFunction merge;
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

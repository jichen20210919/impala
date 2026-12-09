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

#pragma once

#include <memory>
#include <queue>
#include <vector>

#include "common/status.h"
#include "exec/paimon/paimon-key-comparator.h"
#include "exec/paimon/paimon-merge-function.h"
#include "exec/paimon/paimon-run-reader.h"

namespace impala {

class RuntimeState;

/// Streaming k-way merge over one merge unit. Each reader is one file.
/// A single-file unit does not use the priority queue. Dedup is the default
/// reducer; callers pass another PaimonMergeFunction for other engines.
class PaimonMorMerger {
 public:
  /// Defaults to deduplicate when merge_fn is null.
  explicit PaimonMorMerger(
      std::unique_ptr<PaimonMergeFunction> merge_fn = nullptr);

  Status Init(std::vector<std::unique_ptr<PaimonRunReader>> readers);
  Status GetNext(PaimonKeyValue* out, bool* eos);
  void Close(RuntimeState* state);

  bool single_run() const { return single_run_; }

 private:
  struct HeapEntry {
    PaimonKeyValue kv;
    size_t reader_idx = 0;
  };

  struct HeapGreater {
    PaimonKeyComparator cmp;
    bool operator()(const HeapEntry& a, const HeapEntry& b) const {
      return cmp.Compare(a.kv, b.kv) > 0;
    }
  };

  Status Refill(size_t reader_idx);
  Status AdvanceHeap(size_t reader_idx);
  Status EnsureCurrent(size_t reader_idx);
  Status GetNextSingleRun(PaimonKeyValue* out, bool* eos);
  Status GetNextMultiRun(PaimonKeyValue* out, bool* eos);
  Status ValidateBatchOrder(size_t reader_idx);

  std::vector<std::unique_ptr<PaimonRunReader>> readers_;
  std::vector<PaimonKeyValueBatch> batches_;
  std::vector<size_t> batch_pos_;
  std::vector<bool> reader_eos_;
  std::vector<PaimonKeyValue> last_kv_;
  std::vector<bool> has_last_kv_;
  std::priority_queue<HeapEntry, std::vector<HeapEntry>, HeapGreater> heap_;
  std::unique_ptr<PaimonMergeFunction> merge_fn_;
  PaimonKeyComparator cmp_;
  bool inited_ = false;
  bool single_run_ = false;
};

} // namespace impala

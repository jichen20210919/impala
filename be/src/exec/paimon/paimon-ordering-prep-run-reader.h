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
#include <vector>

#include "exec/paimon/paimon-key-comparator.h"
#include "exec/paimon/paimon-run-reader.h"

namespace impala {

/// Materializes a child run and restores merge-comparator order in memory.
/// Eligible NATIVE_MOR Parquet/ORC files are already ordered, so production
/// rarely needs this. Disk spill for oversize prep is intentionally unset:
/// Open() fails closed when {@code max_bytes} would be exceeded.
class PaimonOrderingPrepRunReader : public PaimonRunReader {
 public:
  /// {@code max_bytes} bounds approximate materialized KeyValue payload size
  /// (keys + values + tuple bytes). 0 means unlimited (tests only).
  PaimonOrderingPrepRunReader(std::unique_ptr<PaimonRunReader> child,
      int64_t max_bytes = 0);

  Status Open(RuntimeState* state) override;
  Status Next(PaimonKeyValueBatch* batch, bool* eos) override;
  void Close(RuntimeState* state) override;

  const PaimonRunMetadata& metadata() const override { return meta_; }

  /// True when Open() had to sort because the child was not already ordered.
  bool did_sort() const { return did_sort_; }
  int64_t materialized_bytes() const { return materialized_bytes_; }
  int64_t materialized_rows() const {
    return static_cast<int64_t>(rows_.size());
  }

 private:
  static int64_t EstimateBytes(const PaimonKeyValue& kv);

  std::unique_ptr<PaimonRunReader> child_;
  PaimonRunMetadata meta_;
  PaimonKeyComparator cmp_;
  std::vector<PaimonKeyValue> rows_;
  size_t next_idx_ = 0;
  int64_t max_bytes_ = 0;
  int64_t materialized_bytes_ = 0;
  bool did_sort_ = false;
  bool opened_ = false;
  bool closed_ = false;
};

/// Returns an error when {@code curr} is strictly before {@code prev} in merge
/// order (same physical run must be non-decreasing).
Status CheckPaimonRunNonDecreasing(const PaimonKeyValue& prev,
    const PaimonKeyValue& curr, const PaimonKeyComparator& cmp,
    const char* run_path);

} // namespace impala

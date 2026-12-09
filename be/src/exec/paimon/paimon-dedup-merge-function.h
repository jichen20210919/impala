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

#include <optional>
#include <vector>

#include "exec/paimon/paimon-key-comparator.h"
#include "exec/paimon/paimon-key-value.h"
#include "exec/paimon/paimon-merge-function.h"

namespace impala {

/// Dedup fold: versions are added older to newer. The last version wins.
/// A final DELETE emits no row. Deletion vectors are applied before Add().
class PaimonDedupMergeFunction : public PaimonMergeFunction {
 public:
  void Reset() override;
  void Add(const PaimonKeyValue& kv) override;
  std::optional<PaimonKeyValue> Result() const override;

  /// K-way merge of runs already sorted by PaimonKeyComparator.
  static std::vector<PaimonKeyValue> MergeSortedRuns(
      const std::vector<std::vector<PaimonKeyValue>>& runs,
      const PaimonKeyComparator& cmp = PaimonKeyComparator());

 private:
  bool has_ = false;
  PaimonKeyValue current_;
};

} // namespace impala

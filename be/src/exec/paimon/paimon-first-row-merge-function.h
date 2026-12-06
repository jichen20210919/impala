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
#include <string>
#include <vector>

#include "common/status.h"
#include "exec/paimon/paimon-key-value.h"
#include "exec/paimon/paimon-merge-function.h"

namespace impala {

/// Keeps the first insert/update-after version per key (older→newer feed order).
/// Matches Paimon FirstRowMergeFunction for the scan path (level/high-level
/// compaction flags omitted). Retracts require ignore_delete.
class PaimonFirstRowMergeFunction : public PaimonMergeFunction {
 public:
  PaimonFirstRowMergeFunction() = default;
  explicit PaimonFirstRowMergeFunction(bool ignore_delete);

  void Reset() override;
  void Add(const PaimonKeyValue& kv) override;
  std::optional<PaimonKeyValue> Result() const override;
  Status GetError() const override;

  const std::string& error_message() const { return error_message_; }

  static std::vector<PaimonKeyValue> MergeSortedRunsForTest(
      const std::vector<std::vector<PaimonKeyValue>>& runs,
      bool ignore_delete = false);

 private:
  bool ignore_delete_ = false;
  bool has_ = false;
  PaimonKeyValue first_;
  std::string error_message_;
};

} // namespace impala

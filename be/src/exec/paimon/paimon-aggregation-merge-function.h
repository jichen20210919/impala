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

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "exec/paimon/paimon-key-value.h"
#include "exec/paimon/paimon-merge-function.h"

namespace impala {

class MemPool;
class SlotDescriptor;
class TupleDescriptor;

/// Thin M3 aggregation matrix matching Paimon AggregateMergeFunction defaults:
/// primary_key / last_value / last_non_null_value / sum (BIGINT).
enum class PaimonAggKind {
  PRIMARY_KEY,
  LAST_VALUE,
  LAST_NON_NULL,
  SUM_BIGINT,
};

struct PaimonAggColumnSpec {
  const SlotDescriptor* slot = nullptr;
  PaimonAggKind kind = PaimonAggKind::LAST_NON_NULL;
};

/// Field-aware aggregation over KeyValue::tuple_data. Unit tests may omit
/// column specs and sum KeyValue::value as BIGINT text instead.
class PaimonAggregationMergeFunction : public PaimonMergeFunction {
 public:
  PaimonAggregationMergeFunction() = default;
  PaimonAggregationMergeFunction(const TupleDescriptor* tuple_desc,
      std::vector<PaimonAggColumnSpec> cols, bool remove_record_on_delete,
      MemPool* varlen_pool);

  void Reset() override;
  void Add(const PaimonKeyValue& kv) override;
  std::optional<PaimonKeyValue> Result() const override;

  /// Unit-test helper: k-way merge with value-string BIGINT sums (no slots).
  static std::vector<PaimonKeyValue> MergeSortedRunsForTest(
      const std::vector<std::vector<PaimonKeyValue>>& runs,
      bool remove_record_on_delete = false);

 private:
  void AggregateSlots(const PaimonKeyValue& kv, bool retract);
  void AggregateValueString(const PaimonKeyValue& kv, bool retract);

  const TupleDescriptor* tuple_desc_ = nullptr;
  std::vector<PaimonAggColumnSpec> cols_;
  bool remove_record_on_delete_ = false;
  MemPool* varlen_pool_ = nullptr;

  bool has_ = false;
  bool current_delete_row_ = false;
  PaimonKeyValue current_;
};

PaimonAggKind ParsePaimonAggKind(const std::string& name);

} // namespace impala

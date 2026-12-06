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

#include "exec/paimon/paimon-key-value.h"
#include "exec/paimon/paimon-merge-function.h"

namespace impala {

class MemPool;
class SlotDescriptor;
class TupleDescriptor;

/// Thin partial-update merge (no sequence-group): cover non-null fields from
/// newer versions. Matches Paimon PartialUpdateMergeFunction without field
/// sequence groups. Retracts: ignore_delete skips; remove_record_on_delete
/// drops the key on DELETE; otherwise retracts are rejected (Result empty and
/// error_message set).
class PaimonPartialUpdateMergeFunction : public PaimonMergeFunction {
 public:
  PaimonPartialUpdateMergeFunction() = default;
  PaimonPartialUpdateMergeFunction(const TupleDescriptor* tuple_desc,
      std::vector<const SlotDescriptor*> value_slots, bool remove_record_on_delete,
      bool ignore_delete, MemPool* varlen_pool);

  void Reset() override;
  void Add(const PaimonKeyValue& kv) override;
  std::optional<PaimonKeyValue> Result() const override;
  Status GetError() const override;

  /// Non-empty when a retract was seen without ignore/remove-on-delete.
  const std::string& error_message() const { return error_message_; }

  /// Unit-test helper: value-string last-non-null cover (empty = null).
  static std::vector<PaimonKeyValue> MergeSortedRunsForTest(
      const std::vector<std::vector<PaimonKeyValue>>& runs,
      bool remove_record_on_delete = false, bool ignore_delete = false);

 private:
  void CoverNonNullSlots(const PaimonKeyValue& kv);
  void CoverValueString(const PaimonKeyValue& kv);

  const TupleDescriptor* tuple_desc_ = nullptr;
  std::vector<const SlotDescriptor*> value_slots_;
  bool remove_record_on_delete_ = false;
  bool ignore_delete_ = false;
  MemPool* varlen_pool_ = nullptr;

  bool has_ = false;
  bool current_delete_row_ = false;
  bool meet_insert_ = false;
  PaimonKeyValue current_;
  std::string error_message_;
};

} // namespace impala

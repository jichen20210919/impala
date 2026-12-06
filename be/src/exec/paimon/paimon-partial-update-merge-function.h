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
#include <unordered_set>
#include <vector>

#include "exec/paimon/paimon-key-value.h"
#include "exec/paimon/paimon-merge-function.h"

namespace impala {

class MemPool;
class SlotDescriptor;
class Tuple;
class TupleDescriptor;

/// One fields.<seq>.sequence-group=<cols> binding. Sequence slots are compared
/// ascending (null sequence group = empty / skipped). Protected slots update
/// only when the incoming sequence is not older than the accumulator.
struct PaimonSequenceGroupSpec {
  std::vector<const SlotDescriptor*> sequence_slots;
  std::vector<const SlotDescriptor*> protected_slots;
  /// True when any sequence slot is listed in
  /// partial-update.remove-record-on-sequence-group.
  bool remove_record_on_delete = false;
};

/// Partial-update merge: non-null field cover, optional sequence-group gating,
/// ignore-delete / remove-record-on-delete / remove-record-on-sequence-group.
/// Thin matrix: no nested field aggregators inside sequence groups (cover /
/// null-on-retract only). Sequence slots must be INT or BIGINT.
class PaimonPartialUpdateMergeFunction : public PaimonMergeFunction {
 public:
  PaimonPartialUpdateMergeFunction() = default;
  PaimonPartialUpdateMergeFunction(const TupleDescriptor* tuple_desc,
      std::vector<const SlotDescriptor*> value_slots, bool remove_record_on_delete,
      bool ignore_delete, MemPool* varlen_pool,
      std::vector<PaimonSequenceGroupSpec> sequence_groups = {});

  void Reset() override;
  void Add(const PaimonKeyValue& kv) override;
  std::optional<PaimonKeyValue> Result() const override;
  Status GetError() const override;

  /// Non-empty when a retract was seen without ignore/remove/sequence-group.
  const std::string& error_message() const { return error_message_; }

  /// Unit-test helper: value-string last-non-null cover (empty = null). No
  /// sequence groups.
  static std::vector<PaimonKeyValue> MergeSortedRunsForTest(
      const std::vector<std::vector<PaimonKeyValue>>& runs,
      bool remove_record_on_delete = false, bool ignore_delete = false);

 private:
  void CoverNonNullSlots(const PaimonKeyValue& kv);
  void CoverValueString(const PaimonKeyValue& kv);
  void UpdateWithSequenceGroup(const PaimonKeyValue& kv);
  void RetractWithSequenceGroup(const PaimonKeyValue& kv);
  void CopySlot(Tuple* acc, const Tuple* in, const SlotDescriptor* slot);
  void SetSlotNull(Tuple* acc, const SlotDescriptor* slot);
  /// Returns true when all sequence slots in the group are null on 'in'.
  bool IsEmptySequenceGroup(const Tuple* in, const PaimonSequenceGroupSpec& g) const;
  /// Compare incoming vs accumulator sequence fields. <0 / 0 / >0.
  int CompareSequenceGroup(
      const Tuple* in, const Tuple* acc, const PaimonSequenceGroupSpec& g) const;

  const TupleDescriptor* tuple_desc_ = nullptr;
  std::vector<const SlotDescriptor*> value_slots_;
  std::vector<PaimonSequenceGroupSpec> sequence_groups_;
  /// Slots that appear in any sequence group (update path uses groups).
  std::unordered_set<const SlotDescriptor*> grouped_slots_;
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

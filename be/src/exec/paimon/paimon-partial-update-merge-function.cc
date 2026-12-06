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

#include "exec/paimon/paimon-partial-update-merge-function.h"

#include <queue>
#include <unordered_set>
#include <utility>

#include "exec/paimon/paimon-key-comparator.h"
#include "runtime/descriptors.h"
#include "runtime/mem-pool.h"
#include "runtime/string-value.h"
#include "runtime/tuple.h"
#include "runtime/types.h"

#include "common/names.h"

namespace impala {

namespace {

bool IsRetract(int8_t kind) {
  return kind == PAIMON_KIND_UPDATE_BEFORE || kind == PAIMON_KIND_DELETE;
}

int64_t ReadIntSlot(const Tuple* t, const SlotDescriptor* slot) {
  if (slot->type().type == TYPE_BIGINT) {
    return *reinterpret_cast<const int64_t*>(t->GetSlot(slot->tuple_offset()));
  }
  DCHECK(slot->type().type == TYPE_INT || slot->type().type == TYPE_SMALLINT
      || slot->type().type == TYPE_TINYINT);
  if (slot->type().type == TYPE_INT) {
    return *reinterpret_cast<const int32_t*>(t->GetSlot(slot->tuple_offset()));
  }
  if (slot->type().type == TYPE_SMALLINT) {
    return *reinterpret_cast<const int16_t*>(t->GetSlot(slot->tuple_offset()));
  }
  return *reinterpret_cast<const int8_t*>(t->GetSlot(slot->tuple_offset()));
}

} // namespace

PaimonPartialUpdateMergeFunction::PaimonPartialUpdateMergeFunction(
    const TupleDescriptor* tuple_desc, vector<const SlotDescriptor*> value_slots,
    bool remove_record_on_delete, bool ignore_delete, MemPool* varlen_pool,
    vector<PaimonSequenceGroupSpec> sequence_groups)
  : tuple_desc_(tuple_desc),
    value_slots_(std::move(value_slots)),
    sequence_groups_(std::move(sequence_groups)),
    remove_record_on_delete_(remove_record_on_delete),
    ignore_delete_(ignore_delete),
    varlen_pool_(varlen_pool) {
  for (const PaimonSequenceGroupSpec& g : sequence_groups_) {
    for (const SlotDescriptor* s : g.protected_slots) grouped_slots_.insert(s);
    for (const SlotDescriptor* s : g.sequence_slots) grouped_slots_.insert(s);
  }
}

void PaimonPartialUpdateMergeFunction::Reset() {
  has_ = false;
  current_delete_row_ = false;
  meet_insert_ = false;
  current_ = PaimonKeyValue();
  error_message_.clear();
}

void PaimonPartialUpdateMergeFunction::Add(const PaimonKeyValue& kv) {
  if (kv.physically_deleted) return;
  if (!error_message_.empty()) return;

  if (IsRetract(kv.value_kind)) {
    if (ignore_delete_) return;
    current_.sequence = kv.sequence;
    current_.key = kv.key;
    current_.file_position = kv.file_position;
    if (!sequence_groups_.empty()) {
      if (!has_) {
        // Mirror Paimon init on first retract when sequence groups are set.
        current_ = kv;
        has_ = true;
      }
      RetractWithSequenceGroup(kv);
      return;
    }
    if (remove_record_on_delete_ && kv.value_kind == PAIMON_KIND_DELETE) {
      current_delete_row_ = true;
      current_ = kv;
      has_ = true;
      return;
    }
    error_message_ =
        "Paimon partial-update cannot accept delete/retract records without "
        "ignore-delete, partial-update.remove-record-on-delete, or "
        "sequence-group";
    return;
  }

  current_delete_row_ = false;
  if (!has_) {
    current_ = kv;
    has_ = true;
    meet_insert_ = true;
    return;
  }
  current_.sequence = kv.sequence;
  current_.value_kind = kv.value_kind;
  current_.key = kv.key;
  current_.file_position = kv.file_position;
  if (value_slots_.empty()) {
    CoverValueString(kv);
  } else if (!sequence_groups_.empty()) {
    UpdateWithSequenceGroup(kv);
  } else {
    CoverNonNullSlots(kv);
  }
  meet_insert_ = true;
}

void PaimonPartialUpdateMergeFunction::CoverValueString(const PaimonKeyValue& kv) {
  // Empty string stands for null in the unit-test path.
  if (!kv.value.empty()) current_.value = kv.value;
}

void PaimonPartialUpdateMergeFunction::CopySlot(
    Tuple* acc, const Tuple* in, const SlotDescriptor* slot) {
  DCHECK(slot != nullptr);
  if (in->IsNull(slot->null_indicator_offset())) {
    SetSlotNull(acc, slot);
    return;
  }
  acc->SetNotNull(slot->null_indicator_offset());
  if (slot->type().IsStringType()) {
    const StringValue* src = in->GetStringSlot(slot->tuple_offset());
    char* buf = reinterpret_cast<char*>(varlen_pool_->Allocate(src->Len()));
    memcpy(buf, src->Ptr(), src->Len());
    StringValue* dst = acc->GetStringSlot(slot->tuple_offset());
    dst->Assign(buf, src->Len());
  } else {
    memcpy(acc->GetSlot(slot->tuple_offset()), in->GetSlot(slot->tuple_offset()),
        slot->slot_size());
  }
}

void PaimonPartialUpdateMergeFunction::SetSlotNull(
    Tuple* acc, const SlotDescriptor* slot) {
  acc->SetNull(slot->null_indicator_offset());
}

void PaimonPartialUpdateMergeFunction::CoverNonNullSlots(const PaimonKeyValue& kv) {
  DCHECK(tuple_desc_ != nullptr);
  DCHECK_EQ(kv.tuple_data.size(), tuple_desc_->byte_size());
  if (current_.tuple_data.size() != tuple_desc_->byte_size()) {
    current_.tuple_data = kv.tuple_data;
  }
  Tuple* acc = reinterpret_cast<Tuple*>(&current_.tuple_data[0]);
  const Tuple* in = reinterpret_cast<const Tuple*>(kv.tuple_data.data());
  for (const SlotDescriptor* slot : value_slots_) {
    DCHECK(slot != nullptr);
    if (in->IsNull(slot->null_indicator_offset())) continue;
    CopySlot(acc, in, slot);
  }
}

bool PaimonPartialUpdateMergeFunction::IsEmptySequenceGroup(
    const Tuple* in, const PaimonSequenceGroupSpec& g) const {
  for (const SlotDescriptor* slot : g.sequence_slots) {
    if (!in->IsNull(slot->null_indicator_offset())) return false;
  }
  return true;
}

int PaimonPartialUpdateMergeFunction::CompareSequenceGroup(
    const Tuple* in, const Tuple* acc, const PaimonSequenceGroupSpec& g) const {
  // Ascending UserDefinedSeqComparator: compare sequence fields in order.
  for (const SlotDescriptor* slot : g.sequence_slots) {
    bool in_null = in->IsNull(slot->null_indicator_offset());
    bool acc_null = acc->IsNull(slot->null_indicator_offset());
    if (in_null && acc_null) continue;
    // Nulls sort as lowest (Paimon default for ascending nullable).
    if (in_null) return -1;
    if (acc_null) return 1;
    int64_t iv = ReadIntSlot(in, slot);
    int64_t av = ReadIntSlot(acc, slot);
    if (iv < av) return -1;
    if (iv > av) return 1;
  }
  return 0;
}

void PaimonPartialUpdateMergeFunction::UpdateWithSequenceGroup(
    const PaimonKeyValue& kv) {
  DCHECK(tuple_desc_ != nullptr);
  DCHECK_EQ(kv.tuple_data.size(), tuple_desc_->byte_size());
  if (current_.tuple_data.size() != tuple_desc_->byte_size()) {
    current_.tuple_data = kv.tuple_data;
    return;
  }
  Tuple* acc = reinterpret_cast<Tuple*>(&current_.tuple_data[0]);
  const Tuple* in = reinterpret_cast<const Tuple*>(kv.tuple_data.data());

  // Ungrouped value slots: non-null cover (same as thin partial-update).
  for (const SlotDescriptor* slot : value_slots_) {
    if (grouped_slots_.count(slot) > 0) continue;
    if (in->IsNull(slot->null_indicator_offset())) continue;
    CopySlot(acc, in, slot);
  }

  for (const PaimonSequenceGroupSpec& g : sequence_groups_) {
    if (IsEmptySequenceGroup(in, g)) continue;
    if (CompareSequenceGroup(in, acc, g) < 0) continue;
    // Newer-or-equal sequence: copy all protected fields (incl. sequence).
    for (const SlotDescriptor* slot : g.protected_slots) {
      CopySlot(acc, in, slot);
    }
  }
}

void PaimonPartialUpdateMergeFunction::RetractWithSequenceGroup(
    const PaimonKeyValue& kv) {
  DCHECK(tuple_desc_ != nullptr);
  if (kv.tuple_data.size() != tuple_desc_->byte_size()) return;
  if (current_.tuple_data.size() != tuple_desc_->byte_size()) {
    current_.tuple_data = kv.tuple_data;
    has_ = true;
  }
  Tuple* acc = reinterpret_cast<Tuple*>(&current_.tuple_data[0]);
  const Tuple* in = reinterpret_cast<const Tuple*>(kv.tuple_data.data());

  for (const PaimonSequenceGroupSpec& g : sequence_groups_) {
    if (IsEmptySequenceGroup(in, g)) continue;
    if (CompareSequenceGroup(in, acc, g) < 0) continue;
    if (g.remove_record_on_delete && kv.value_kind == PAIMON_KIND_DELETE) {
      current_delete_row_ = true;
      current_ = kv;
      has_ = true;
      return;
    }
    // Retract: update sequence fields, null out other protected fields.
    std::unordered_set<const SlotDescriptor*> seq_set(
        g.sequence_slots.begin(), g.sequence_slots.end());
    for (const SlotDescriptor* slot : g.protected_slots) {
      if (seq_set.count(slot) > 0) {
        CopySlot(acc, in, slot);
      } else {
        SetSlotNull(acc, slot);
      }
    }
  }
}

std::optional<PaimonKeyValue> PaimonPartialUpdateMergeFunction::Result() const {
  if (!error_message_.empty()) return std::nullopt;
  if (!has_) return std::nullopt;
  if (current_delete_row_) return std::nullopt;
  if (!meet_insert_ && current_.value_kind == PAIMON_KIND_DELETE) {
    return std::nullopt;
  }
  PaimonKeyValue out = current_;
  out.value_kind = PAIMON_KIND_INSERT;
  return out;
}

Status PaimonPartialUpdateMergeFunction::GetError() const {
  if (!error_message_.empty()) return Status(error_message_);
  return Status::OK();
}

std::vector<PaimonKeyValue> PaimonPartialUpdateMergeFunction::MergeSortedRunsForTest(
    const vector<vector<PaimonKeyValue>>& runs, bool remove_record_on_delete,
    bool ignore_delete) {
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
  PaimonPartialUpdateMergeFunction merge(
      /* tuple_desc */ nullptr, /* value_slots */ {}, remove_record_on_delete,
      ignore_delete, /* varlen_pool */ nullptr);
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

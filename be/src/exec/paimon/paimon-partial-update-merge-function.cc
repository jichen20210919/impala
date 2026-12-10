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

#include <cstring>
#include <queue>
#include <unordered_set>
#include <utility>

#include "exec/paimon/paimon-key-comparator.h"
#include "runtime/descriptors.h"
#include "runtime/mem-pool.h"
#include "runtime/string-value.h"
#include "runtime/tuple.h"

#include "common/names.h"

namespace impala {

namespace {

bool IsRetract(int8_t kind) {
  return kind == PAIMON_KIND_UPDATE_BEFORE || kind == PAIMON_KIND_DELETE;
}

Tuple* MutableTuple(PaimonKeyValue* kv) {
  if (!kv->tuple_data.empty()) {
    return reinterpret_cast<Tuple*>(&kv->tuple_data[0]);
  }
  return const_cast<Tuple*>(kv->GetTuple());
}

int64_t ReadIntSlot(const Tuple* tuple, const SlotDescriptor* slot) {
  if (slot->type().type == TYPE_BIGINT) {
    return *reinterpret_cast<const int64_t*>(tuple->GetSlot(slot->tuple_offset()));
  }
  DCHECK_EQ(slot->type().type, TYPE_INT);
  return *reinterpret_cast<const int32_t*>(tuple->GetSlot(slot->tuple_offset()));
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
  for (const PaimonSequenceGroupSpec& group : sequence_groups_) {
    for (const SlotDescriptor* slot : group.protected_slots) {
      grouped_slots_.insert(slot);
    }
    for (const SlotDescriptor* slot : group.sequence_slots) {
      grouped_slots_.insert(slot);
    }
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
  if (!error_message_.empty()) return;

  if (IsRetract(kv.value_kind)) {
    if (ignore_delete_) return;
    if (!sequence_groups_.empty()) {
      if (!has_) {
        current_ = kv;
        has_ = true;
      }
      current_.sequence = kv.sequence;
      current_.key_fields = kv.key_fields;
      current_.file_position = kv.file_position;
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
  current_.key_fields = kv.key_fields;
  current_.file_position = kv.file_position;
  if (!sequence_groups_.empty()) {
    UpdateWithSequenceGroup(kv);
  } else if (value_slots_.empty()) {
    CoverValueString(kv);
  } else {
    CoverNonNullSlots(kv);
  }
  meet_insert_ = true;
}

void PaimonPartialUpdateMergeFunction::CoverValueString(const PaimonKeyValue& kv) {
  if (!kv.value.empty()) current_.value = kv.value;
}

void PaimonPartialUpdateMergeFunction::CopySlot(
    Tuple* acc, const Tuple* in, const SlotDescriptor* slot) {
  if (in->IsNull(slot->null_indicator_offset())) {
    SetSlotNull(acc, slot);
    return;
  }
  acc->SetNotNull(slot->null_indicator_offset());
  if (slot->type().IsStringType()) {
    DCHECK(varlen_pool_ != nullptr);
    const StringValue* src = in->GetStringSlot(slot->tuple_offset());
    StringValue* dst = acc->GetStringSlot(slot->tuple_offset());
    if (src->Len() <= 0) {
      dst->Assign(nullptr, 0);
      return;
    }
    char* buf = reinterpret_cast<char*>(varlen_pool_->Allocate(src->Len()));
    memcpy(buf, src->Ptr(), src->Len());
    dst->Assign(buf, src->Len());
    return;
  }
  memcpy(acc->GetSlot(slot->tuple_offset()), in->GetSlot(slot->tuple_offset()),
      slot->slot_size());
}

void PaimonPartialUpdateMergeFunction::SetSlotNull(
    Tuple* acc, const SlotDescriptor* slot) {
  acc->SetNull(slot->null_indicator_offset());
}

bool PaimonPartialUpdateMergeFunction::IsEmptySequenceGroup(
    const Tuple* in, const PaimonSequenceGroupSpec& group) const {
  for (const SlotDescriptor* slot : group.sequence_slots) {
    if (!in->IsNull(slot->null_indicator_offset())) return false;
  }
  return true;
}

int PaimonPartialUpdateMergeFunction::CompareSequenceGroup(
    const Tuple* in, const Tuple* acc, const PaimonSequenceGroupSpec& group) const {
  for (const SlotDescriptor* slot : group.sequence_slots) {
    const bool in_null = in->IsNull(slot->null_indicator_offset());
    const bool acc_null = acc->IsNull(slot->null_indicator_offset());
    if (in_null && acc_null) continue;
    if (in_null) return -1;
    if (acc_null) return 1;
    const int64_t incoming = ReadIntSlot(in, slot);
    const int64_t accumulated = ReadIntSlot(acc, slot);
    if (incoming < accumulated) return -1;
    if (incoming > accumulated) return 1;
  }
  return 0;
}

void PaimonPartialUpdateMergeFunction::UpdateWithSequenceGroup(
    const PaimonKeyValue& kv) {
  DCHECK(tuple_desc_ != nullptr);
  const Tuple* in = kv.GetTuple();
  if (in == nullptr) return;
  if (MutableTuple(&current_) == nullptr) {
    current_.SetOwnedTuple(in, tuple_desc_->byte_size());
    return;
  }
  Tuple* acc = MutableTuple(&current_);
  for (const SlotDescriptor* slot : value_slots_) {
    if (grouped_slots_.count(slot) > 0) continue;
    if (in->IsNull(slot->null_indicator_offset())) continue;
    CopySlot(acc, in, slot);
  }
  for (const PaimonSequenceGroupSpec& group : sequence_groups_) {
    if (IsEmptySequenceGroup(in, group)) continue;
    if (CompareSequenceGroup(in, acc, group) < 0) continue;
    for (const SlotDescriptor* slot : group.protected_slots) {
      CopySlot(acc, in, slot);
    }
  }
}

void PaimonPartialUpdateMergeFunction::RetractWithSequenceGroup(
    const PaimonKeyValue& kv) {
  DCHECK(tuple_desc_ != nullptr);
  const Tuple* in = kv.GetTuple();
  if (in == nullptr) return;
  if (MutableTuple(&current_) == nullptr) {
    current_.SetOwnedTuple(in, tuple_desc_->byte_size());
    has_ = true;
  }
  Tuple* acc = MutableTuple(&current_);
  for (const PaimonSequenceGroupSpec& group : sequence_groups_) {
    if (IsEmptySequenceGroup(in, group)) continue;
    if (CompareSequenceGroup(in, acc, group) < 0) continue;
    if (group.remove_record_on_delete && kv.value_kind == PAIMON_KIND_DELETE) {
      current_delete_row_ = true;
      current_ = kv;
      has_ = true;
      return;
    }
    std::unordered_set<const SlotDescriptor*> seq_slots(
        group.sequence_slots.begin(), group.sequence_slots.end());
    for (const SlotDescriptor* slot : group.protected_slots) {
      if (seq_slots.count(slot) > 0) CopySlot(acc, in, slot);
      else SetSlotNull(acc, slot);
    }
  }
}

void PaimonPartialUpdateMergeFunction::CoverNonNullSlots(const PaimonKeyValue& kv) {
  DCHECK(tuple_desc_ != nullptr);
  const Tuple* in = kv.GetTuple();
  if (in == nullptr) return;
  if (MutableTuple(&current_) == nullptr) {
    current_.SetOwnedTuple(in, tuple_desc_->byte_size());
  }
  Tuple* acc = MutableTuple(&current_);
  DCHECK(acc != nullptr);
  for (const SlotDescriptor* slot : value_slots_) {
    DCHECK(slot != nullptr);
    if (in->IsNull(slot->null_indicator_offset())) continue;
    CopySlot(acc, in, slot);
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
    if (!runs[r].empty()) heap.push(HeapEntry{runs[r][0], Cursor{r, 0}});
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
    if (!merge.GetError().ok()) continue;
    std::optional<PaimonKeyValue> result = merge.Result();
    if (result.has_value()) out.push_back(std::move(*result));
  }
  return out;
}

} // namespace impala

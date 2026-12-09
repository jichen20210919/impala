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

#include "exec/paimon/paimon-aggregation-merge-function.h"

#include <cctype>
#include <cstring>
#include <queue>
#include <utility>

#include "exec/paimon/paimon-key-comparator.h"
#include "runtime/descriptors.h"
#include "runtime/mem-pool.h"
#include "runtime/string-value.h"
#include "runtime/tuple.h"

#include "common/names.h"

namespace impala {

namespace {

string ToLower(string s) {
  for (char& c : s) c = static_cast<char>(::tolower(static_cast<unsigned char>(c)));
  return s;
}

bool IsRetract(int8_t kind) {
  return kind == PAIMON_KIND_UPDATE_BEFORE || kind == PAIMON_KIND_DELETE;
}

int64_t ParseInt64(const string& s) {
  if (s.empty()) return 0;
  return std::stoll(s);
}

Tuple* MutableTuple(PaimonKeyValue* kv) {
  if (!kv->tuple_data.empty()) {
    return reinterpret_cast<Tuple*>(&kv->tuple_data[0]);
  }
  return const_cast<Tuple*>(kv->GetTuple());
}

} // namespace

bool ParsePaimonAggKind(const string& name, PaimonAggKind* out) {
  DCHECK(out != nullptr);
  string n = ToLower(name);
  if (n == "sum") {
    *out = PaimonAggKind::SUM_BIGINT;
    return true;
  }
  if (n == "last_value") {
    *out = PaimonAggKind::LAST_VALUE;
    return true;
  }
  if (n == "last_non_null_value" || n == "last_non_null") {
    *out = PaimonAggKind::LAST_NON_NULL;
    return true;
  }
  if (n == "primary_key") {
    *out = PaimonAggKind::PRIMARY_KEY;
    return true;
  }
  return false;
}

PaimonAggregationMergeFunction::PaimonAggregationMergeFunction(
    const TupleDescriptor* tuple_desc, vector<PaimonAggColumnSpec> cols,
    bool remove_record_on_delete, MemPool* varlen_pool)
  : tuple_desc_(tuple_desc),
    cols_(std::move(cols)),
    remove_record_on_delete_(remove_record_on_delete),
    varlen_pool_(varlen_pool) {}

void PaimonAggregationMergeFunction::Reset() {
  has_ = false;
  current_delete_row_ = false;
  current_ = PaimonKeyValue();
}

void PaimonAggregationMergeFunction::Add(const PaimonKeyValue& kv) {
  current_delete_row_ =
      remove_record_on_delete_ && kv.value_kind == PAIMON_KIND_DELETE;
  if (current_delete_row_) {
    current_ = kv;
    has_ = true;
    return;
  }
  const bool retract = IsRetract(kv.value_kind);
  if (!has_) {
    // A leading retract mirrors Paimon: retract(null, x) is -x for sum and
    // null for last_non_null_value.
    current_ = kv;
    has_ = true;
    if (cols_.empty()) {
      if (retract && !kv.value.empty()) {
        current_.value = std::to_string(-ParseInt64(kv.value));
      }
    } else if (retract) {
      DCHECK(tuple_desc_ != nullptr);
      current_.SetOwnedTuple(nullptr, tuple_desc_->byte_size());
      Tuple* acc = MutableTuple(&current_);
      Tuple::ClearNullBits(acc, tuple_desc_->null_bytes_offset(),
          tuple_desc_->num_null_bytes());
      AggregateSlots(kv, /* retract */ true);
    }
    return;
  }
  current_.sequence = kv.sequence;
  current_.value_kind = kv.value_kind;
  current_.key_fields = kv.key_fields;
  current_.file_position = kv.file_position;
  if (cols_.empty()) {
    AggregateValueString(kv, retract);
  } else {
    AggregateSlots(kv, retract);
  }
}

void PaimonAggregationMergeFunction::AggregateValueString(
    const PaimonKeyValue& kv, bool retract) {
  int64_t acc = current_.value.empty() ? 0 : ParseInt64(current_.value);
  int64_t input = kv.value.empty() ? 0 : ParseInt64(kv.value);
  // Empty text is the unit-test stand-in for NULL. Sum keeps the other side.
  if (kv.value.empty() && !current_.value.empty() && !retract) return;
  if (current_.value.empty() && !kv.value.empty() && !retract) {
    current_.value = kv.value;
    return;
  }
  if (retract) {
    if (current_.value.empty()) {
      current_.value = std::to_string(-input);
    } else if (!kv.value.empty()) {
      current_.value = std::to_string(acc - input);
    }
  } else {
    current_.value = std::to_string(acc + input);
  }
}

void PaimonAggregationMergeFunction::CopySlot(
    const Tuple* in, Tuple* acc, const SlotDescriptor* slot) {
  DCHECK(in != nullptr);
  DCHECK(acc != nullptr);
  DCHECK(slot != nullptr);
  if (in->IsNull(slot->null_indicator_offset())) {
    acc->SetNull(slot->null_indicator_offset());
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

void PaimonAggregationMergeFunction::AggregateSlots(
    const PaimonKeyValue& kv, bool retract) {
  DCHECK(tuple_desc_ != nullptr);
  const Tuple* in = kv.GetTuple();
  if (in == nullptr) return;
  if (MutableTuple(&current_) == nullptr) {
    current_.SetOwnedTuple(in, tuple_desc_->byte_size());
  }
  Tuple* acc = MutableTuple(&current_);
  DCHECK(acc != nullptr);
  for (const PaimonAggColumnSpec& col : cols_) {
    const SlotDescriptor* slot = col.slot;
    DCHECK(slot != nullptr);
    const bool in_null = in->IsNull(slot->null_indicator_offset());
    const bool acc_null = acc->IsNull(slot->null_indicator_offset());
    switch (col.kind) {
      case PaimonAggKind::PRIMARY_KEY:
      case PaimonAggKind::LAST_VALUE:
        CopySlot(in, acc, slot);
        break;
      case PaimonAggKind::LAST_NON_NULL: {
        // Paimon FieldLastNonNullValueAgg::retract: a non-null retract is null.
        if (retract) {
          if (!in_null) acc->SetNull(slot->null_indicator_offset());
          break;
        }
        if (in_null) break;
        CopySlot(in, acc, slot);
        break;
      }
      case PaimonAggKind::SUM_BIGINT: {
        DCHECK(slot->type().type == TYPE_BIGINT);
        const int64_t* in_val = reinterpret_cast<const int64_t*>(
            in->GetSlot(slot->tuple_offset()));
        int64_t* acc_val = acc->GetBigIntSlot(slot->tuple_offset());
        if (retract) {
          if (acc_null && in_null) break;
          if (acc_null) {
            acc->SetNotNull(slot->null_indicator_offset());
            *acc_val = -(*in_val);
          } else if (!in_null) {
            *acc_val -= *in_val;
          }
        } else {
          if (acc_null && in_null) break;
          if (acc_null) {
            acc->SetNotNull(slot->null_indicator_offset());
            *acc_val = *in_val;
          } else if (!in_null) {
            *acc_val += *in_val;
          }
        }
        break;
      }
    }
  }
}

std::optional<PaimonKeyValue> PaimonAggregationMergeFunction::Result() const {
  if (!has_) return std::nullopt;
  if (current_delete_row_) return std::nullopt;
  if (current_.value_kind == PAIMON_KIND_DELETE && remove_record_on_delete_) {
    return std::nullopt;
  }
  PaimonKeyValue out = current_;
  // A surviving aggregate is an insert-like row for the scan.
  out.value_kind = PAIMON_KIND_INSERT;
  return out;
}

std::vector<PaimonKeyValue> PaimonAggregationMergeFunction::MergeSortedRunsForTest(
    const vector<vector<PaimonKeyValue>>& runs, bool remove_record_on_delete) {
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
  PaimonAggregationMergeFunction merge(
      /* tuple_desc */ nullptr, /* cols */ {}, remove_record_on_delete,
      /* varlen_pool */ nullptr);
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
    std::optional<PaimonKeyValue> result = merge.Result();
    if (result.has_value()) out.push_back(std::move(*result));
  }
  return out;
}

} // namespace impala

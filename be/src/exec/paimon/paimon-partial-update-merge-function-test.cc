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

#include "common/object-pool.h"
#include "gen-cpp/Descriptors_types.h"
#include "rpc/thrift-util.h"
#include "runtime/descriptors.h"
#include "runtime/mem-pool.h"
#include "runtime/mem-tracker.h"
#include "runtime/string-value.h"
#include "runtime/tuple.h"
#include "runtime/types.h"
#include "testutil/gtest-util.h"
#include "util/bit-util.h"

#include "common/names.h"

namespace impala {

namespace {

PaimonKeyValue Kv(const string& key, int64_t seq, int8_t kind, const string& value,
    int64_t pos = -1, bool deleted = false) {
  PaimonKeyValue kv;
  kv.key = key;
  kv.sequence = seq;
  kv.value_kind = kind;
  kv.value = value;
  kv.file_position = pos;
  kv.physically_deleted = deleted;
  return kv;
}

/// Tuple layout: slot0=INT seq, slot1=STRING v (nullable).
Status MakeSeqGroupTuple(ObjectPool* pool, TupleDescriptor** tuple_desc) {
  vector<ColumnType> types = {ColumnType(TYPE_INT), ColumnType(TYPE_STRING)};
  vector<TSlotDescriptor> slots;
  int offset = 0;
  for (int i = 0; i < types.size(); ++i) {
    TSlotDescriptor slot;
    slot.__set_id(i);
    slot.__set_parent(0);
    slot.__set_slotType(types[i].ToThrift());
    slot.__set_materializedPath(vector<int>(1, i));
    slot.__set_byteOffset(offset);
    slot.__set_slotIdx(i);
    slots.push_back(slot);
    offset += BitUtil::RoundUp(types[i].GetSlotSize(), 16);
  }
  const int num_null_bytes = BitUtil::Ceil(types.size(), 8);
  for (int i = 0; i < types.size(); ++i) {
    slots[i].__set_nullIndicatorByte(offset + i / 8);
    slots[i].__set_nullIndicatorBit(i % 8);
  }
  TTupleDescriptor tuple;
  tuple.__set_id(0);
  tuple.__set_byteSize(offset + num_null_bytes);
  tuple.__set_numNullBytes(num_null_bytes);
  TDescriptorTable thrift_tbl;
  thrift_tbl.__set_slotDescriptors(slots);
  thrift_tbl.__set_tupleDescriptors(vector<TTupleDescriptor>(1, tuple));
  TDescriptorTableSerialized serialized;
  ThriftSerializer serializer(false);
  RETURN_IF_ERROR(serializer.SerializeToString(&thrift_tbl, &serialized.thrift_desc_tbl));
  DescriptorTbl* desc_tbl = nullptr;
  RETURN_IF_ERROR(DescriptorTbl::Create(pool, serialized, &desc_tbl));
  *tuple_desc = desc_tbl->GetTupleDescriptor(0);
  return Status::OK();
}

void FillKv(PaimonKeyValue* kv, const TupleDescriptor* td, const SlotDescriptor* seq_slot,
    const SlotDescriptor* v_slot, MemPool* pool, int64_t file_seq, int8_t kind,
    int32_t seq_val, bool seq_null, const string* v) {
  kv->key = "1";
  kv->sequence = file_seq;
  kv->value_kind = kind;
  kv->tuple_data.assign(td->byte_size(), 0);
  Tuple* t = reinterpret_cast<Tuple*>(&kv->tuple_data[0]);
  t->Init(td->byte_size());
  if (seq_null) {
    t->SetNull(seq_slot->null_indicator_offset());
  } else {
    t->SetNotNull(seq_slot->null_indicator_offset());
    *reinterpret_cast<int32_t*>(t->GetSlot(seq_slot->tuple_offset())) = seq_val;
  }
  if (v == nullptr) {
    t->SetNull(v_slot->null_indicator_offset());
  } else {
    t->SetNotNull(v_slot->null_indicator_offset());
    char* buf = reinterpret_cast<char*>(pool->Allocate(v->size()));
    memcpy(buf, v->data(), v->size());
    t->GetStringSlot(v_slot->tuple_offset())->Assign(buf, v->size());
  }
}

string ReadV(const PaimonKeyValue& kv, const SlotDescriptor* v_slot) {
  const Tuple* t = reinterpret_cast<const Tuple*>(kv.tuple_data.data());
  if (t->IsNull(v_slot->null_indicator_offset())) return "";
  const StringValue* sv = t->GetStringSlot(v_slot->tuple_offset());
  return string(sv->Ptr(), sv->Len());
}

int32_t ReadSeq(const PaimonKeyValue& kv, const SlotDescriptor* seq_slot) {
  const Tuple* t = reinterpret_cast<const Tuple*>(kv.tuple_data.data());
  if (t->IsNull(seq_slot->null_indicator_offset())) return -1;
  return *reinterpret_cast<const int32_t*>(t->GetSlot(seq_slot->tuple_offset()));
}

} // namespace

TEST(PaimonPartialUpdateMergeFunctionTest, NullDoesNotOverwrite) {
  PaimonPartialUpdateMergeFunction merge;
  merge.Reset();
  merge.Add(Kv("1", 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv("1", 2, PAIMON_KIND_UPDATE_AFTER, "")); // null
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ(r->value, "a");
}

TEST(PaimonPartialUpdateMergeFunctionTest, NonNullCovers) {
  PaimonPartialUpdateMergeFunction merge;
  merge.Reset();
  merge.Add(Kv("1", 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv("1", 2, PAIMON_KIND_UPDATE_AFTER, "b"));
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ(r->value, "b");
}

TEST(PaimonPartialUpdateMergeFunctionTest, RemoveRecordOnDelete) {
  PaimonPartialUpdateMergeFunction merge(
      nullptr, {}, /* remove */ true, /* ignore */ false, nullptr);
  merge.Reset();
  merge.Add(Kv("1", 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv("1", 2, PAIMON_KIND_DELETE, ""));
  EXPECT_FALSE(merge.Result().has_value());
  EXPECT_TRUE(merge.error_message().empty());
}

TEST(PaimonPartialUpdateMergeFunctionTest, IgnoreDelete) {
  PaimonPartialUpdateMergeFunction merge(
      nullptr, {}, /* remove */ false, /* ignore */ true, nullptr);
  merge.Reset();
  merge.Add(Kv("1", 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv("1", 2, PAIMON_KIND_DELETE, ""));
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ(r->value, "a");
}

TEST(PaimonPartialUpdateMergeFunctionTest, BareDeleteErrors) {
  PaimonPartialUpdateMergeFunction merge;
  merge.Reset();
  merge.Add(Kv("1", 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv("1", 2, PAIMON_KIND_DELETE, ""));
  EXPECT_FALSE(merge.Result().has_value());
  EXPECT_FALSE(merge.error_message().empty());
}

TEST(PaimonPartialUpdateMergeFunctionTest, MergeRunsPartialCover) {
  vector<PaimonKeyValue> run_a = {Kv("1", 1, PAIMON_KIND_INSERT, "a", 0)};
  vector<PaimonKeyValue> run_b = {Kv("1", 5, PAIMON_KIND_UPDATE_AFTER, "", 0)};
  auto out = PaimonPartialUpdateMergeFunction::MergeSortedRunsForTest({run_a, run_b});
  ASSERT_EQ(out.size(), 1);
  EXPECT_EQ(out[0].value, "a");
}

TEST(PaimonPartialUpdateMergeFunctionTest, SequenceGroupKeepsNewer) {
  ObjectPool obj_pool;
  TupleDescriptor* td = nullptr;
  ASSERT_OK(MakeSeqGroupTuple(&obj_pool, &td));
  SlotDescriptor* seq_slot = td->slots()[0];
  SlotDescriptor* v_slot = td->slots()[1];
  MemTracker tracker;
  MemPool pool(&tracker);
  PaimonSequenceGroupSpec g;
  g.sequence_slots = {seq_slot};
  g.protected_slots = {seq_slot, v_slot};
  string a = "a";
  string b = "b";
  PaimonPartialUpdateMergeFunction merge(td, {seq_slot, v_slot}, false, false, &pool, {g});
  PaimonKeyValue k1, k2;
  FillKv(&k1, td, seq_slot, v_slot, &pool, 1, PAIMON_KIND_INSERT, 1, false, &a);
  FillKv(&k2, td, seq_slot, v_slot, &pool, 2, PAIMON_KIND_UPDATE_AFTER, 2, false, &b);
  merge.Reset();
  merge.Add(k1);
  merge.Add(k2);
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ(ReadV(*r, v_slot), "b");
  EXPECT_EQ(ReadSeq(*r, seq_slot), 2);
  pool.FreeAll();
}

TEST(PaimonPartialUpdateMergeFunctionTest, SequenceGroupIgnoresOlder) {
  ObjectPool obj_pool;
  TupleDescriptor* td = nullptr;
  ASSERT_OK(MakeSeqGroupTuple(&obj_pool, &td));
  SlotDescriptor* seq_slot = td->slots()[0];
  SlotDescriptor* v_slot = td->slots()[1];
  MemTracker tracker;
  MemPool pool(&tracker);
  PaimonSequenceGroupSpec g;
  g.sequence_slots = {seq_slot};
  g.protected_slots = {seq_slot, v_slot};
  string a = "a";
  string b = "b";
  PaimonPartialUpdateMergeFunction merge(td, {seq_slot, v_slot}, false, false, &pool, {g});
  PaimonKeyValue k1, k2;
  FillKv(&k1, td, seq_slot, v_slot, &pool, 1, PAIMON_KIND_INSERT, 5, false, &a);
  FillKv(&k2, td, seq_slot, v_slot, &pool, 2, PAIMON_KIND_UPDATE_AFTER, 1, false, &b);
  merge.Reset();
  merge.Add(k1);
  merge.Add(k2);
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ(ReadV(*r, v_slot), "a");
  EXPECT_EQ(ReadSeq(*r, seq_slot), 5);
  pool.FreeAll();
}

TEST(PaimonPartialUpdateMergeFunctionTest, SequenceGroupRetractNullsField) {
  ObjectPool obj_pool;
  TupleDescriptor* td = nullptr;
  ASSERT_OK(MakeSeqGroupTuple(&obj_pool, &td));
  SlotDescriptor* seq_slot = td->slots()[0];
  SlotDescriptor* v_slot = td->slots()[1];
  MemTracker tracker;
  MemPool pool(&tracker);
  PaimonSequenceGroupSpec g;
  g.sequence_slots = {seq_slot};
  g.protected_slots = {seq_slot, v_slot};
  string a = "a";
  PaimonPartialUpdateMergeFunction merge(td, {seq_slot, v_slot}, false, false, &pool, {g});
  PaimonKeyValue k1, k2;
  FillKv(&k1, td, seq_slot, v_slot, &pool, 1, PAIMON_KIND_INSERT, 1, false, &a);
  FillKv(&k2, td, seq_slot, v_slot, &pool, 2, PAIMON_KIND_DELETE, 2, false, nullptr);
  merge.Reset();
  merge.Add(k1);
  merge.Add(k2);
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ(ReadV(*r, v_slot), "");
  EXPECT_EQ(ReadSeq(*r, seq_slot), 2);
  pool.FreeAll();
}

} // namespace impala

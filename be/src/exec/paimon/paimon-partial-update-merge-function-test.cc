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
#include <memory>

#include "common/object-pool.h"
#include "runtime/descriptors.h"
#include "runtime/mem-pool.h"
#include "runtime/mem-tracker.h"
#include "runtime/string-value.h"
#include "runtime/tuple.h"
#include "service/frontend.h"
#include "testutil/desc-tbl-builder.h"
#include "testutil/gtest-util.h"

#include "common/names.h"

namespace impala {

namespace {

PaimonKeyField IntField(int32_t value) {
  return PaimonKeyField::FromBytes(ColumnType(TYPE_INT), &value, sizeof(value));
}

PaimonKeyValue Kv(int32_t key, int64_t sequence, int8_t kind, const string& value) {
  PaimonKeyValue kv;
  kv.key_fields.push_back(IntField(key));
  kv.sequence = sequence;
  kv.value_kind = kind;
  kv.value = value;
  return kv;
}

int32_t KeyOf(const PaimonKeyValue& kv) {
  DCHECK(!kv.key_fields.empty());
  return *reinterpret_cast<const int32_t*>(kv.key_fields[0].bytes.data());
}

} // namespace

TEST(PaimonPartialUpdateMergeFunctionTest, NullDoesNotOverwrite) {
  PaimonPartialUpdateMergeFunction merge;
  merge.Reset();
  merge.Add(Kv(1, 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv(1, 2, PAIMON_KIND_UPDATE_AFTER, ""));
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ("a", r->value);
  EXPECT_EQ(PAIMON_KIND_INSERT, r->value_kind);
}

TEST(PaimonPartialUpdateMergeFunctionTest, NonNullCovers) {
  PaimonPartialUpdateMergeFunction merge;
  merge.Reset();
  merge.Add(Kv(1, 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv(1, 2, PAIMON_KIND_UPDATE_AFTER, "b"));
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ("b", r->value);
}

TEST(PaimonPartialUpdateMergeFunctionTest, RemoveRecordOnDelete) {
  PaimonPartialUpdateMergeFunction merge(
      nullptr, {}, /* remove */ true, /* ignore */ false, nullptr);
  merge.Reset();
  merge.Add(Kv(1, 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv(1, 2, PAIMON_KIND_DELETE, ""));
  EXPECT_FALSE(merge.Result().has_value());
  EXPECT_TRUE(merge.error_message().empty());
  EXPECT_TRUE(merge.GetError().ok());
}

TEST(PaimonPartialUpdateMergeFunctionTest, IgnoreDelete) {
  PaimonPartialUpdateMergeFunction merge(
      nullptr, {}, /* remove */ false, /* ignore */ true, nullptr);
  merge.Reset();
  merge.Add(Kv(1, 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv(1, 2, PAIMON_KIND_DELETE, ""));
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ("a", r->value);
}

TEST(PaimonPartialUpdateMergeFunctionTest, BareDeleteErrors) {
  PaimonPartialUpdateMergeFunction merge;
  merge.Reset();
  merge.Add(Kv(1, 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv(1, 2, PAIMON_KIND_DELETE, ""));
  EXPECT_FALSE(merge.Result().has_value());
  EXPECT_FALSE(merge.GetError().ok());
}

TEST(PaimonPartialUpdateMergeFunctionTest, MergeRunsPartialCover) {
  vector<PaimonKeyValue> run_a = {
      Kv(2, 1, PAIMON_KIND_INSERT, "a"),
      Kv(10, 1, PAIMON_KIND_INSERT, "ten"),
  };
  vector<PaimonKeyValue> run_b = {
      Kv(2, 5, PAIMON_KIND_UPDATE_AFTER, ""),
      Kv(10, 4, PAIMON_KIND_UPDATE_AFTER, "later"),
  };
  vector<PaimonKeyValue> out =
      PaimonPartialUpdateMergeFunction::MergeSortedRunsForTest({run_a, run_b});
  ASSERT_EQ(2, out.size());
  EXPECT_EQ(2, KeyOf(out[0]));
  EXPECT_EQ("a", out[0].value);
  EXPECT_EQ(10, KeyOf(out[1]));
  EXPECT_EQ("later", out[1].value);
}

// Slots: id INT, v STRING, sg BIGINT. Sequence group protects v by sg.
TEST(PaimonPartialUpdateMergeFunctionTest, SequenceGroupKeepsNewer) {
  ObjectPool obj_pool;
  unique_ptr<Frontend> fe(new Frontend());
  DescriptorTblBuilder builder(fe.get(), &obj_pool);
  builder.DeclareTuple() << TYPE_INT << TYPE_STRING << TYPE_BIGINT;
  DescriptorTbl* desc_tbl = builder.Build();
  const TupleDescriptor* td = desc_tbl->GetTupleDescriptor(0);
  ASSERT_NE(td, nullptr);
  ASSERT_EQ(3, td->slots().size());
  const SlotDescriptor* id_slot = td->slots()[0];
  const SlotDescriptor* v_slot = td->slots()[1];
  const SlotDescriptor* sg_slot = td->slots()[2];
  MemTracker tracker;
  MemPool pool(&tracker);
  struct FreePool {
    MemPool* pool;
    ~FreePool() { pool->FreeAll(); }
  } free_pool{&pool};

  auto make_row = [&](int32_t id, const char* text, bool text_null, int64_t seq,
      bool seq_null, int8_t kind) {
    Tuple* tuple = Tuple::Create(td->byte_size(), &pool);
    tuple->SetNotNull(id_slot->null_indicator_offset());
    *reinterpret_cast<int32_t*>(tuple->GetSlot(id_slot->tuple_offset())) = id;
    if (text_null) {
      tuple->SetNull(v_slot->null_indicator_offset());
    } else {
      tuple->SetNotNull(v_slot->null_indicator_offset());
      int len = static_cast<int>(strlen(text));
      char* buf = reinterpret_cast<char*>(pool.Allocate(len));
      memcpy(buf, text, len);
      tuple->GetStringSlot(v_slot->tuple_offset())->Assign(buf, len);
    }
    if (seq_null) {
      tuple->SetNull(sg_slot->null_indicator_offset());
    } else {
      tuple->SetNotNull(sg_slot->null_indicator_offset());
      *tuple->GetBigIntSlot(sg_slot->tuple_offset()) = seq;
    }
    PaimonKeyValue kv;
    kv.key_fields.push_back(IntField(id));
    kv.value_kind = kind;
    kv.sequence = seq;
    kv.SetBorrowedTuple(tuple, td->byte_size());
    return kv;
  };

  PaimonSequenceGroupSpec group;
  group.sequence_slots.push_back(sg_slot);
  group.protected_slots.push_back(sg_slot);
  group.protected_slots.push_back(v_slot);
  vector<const SlotDescriptor*> value_slots = {id_slot, v_slot, sg_slot};
  PaimonPartialUpdateMergeFunction merge(
      td, value_slots, false, false, &pool, {group});
  merge.Reset();
  merge.Add(make_row(1, "new", false, 2, false, PAIMON_KIND_INSERT));
  merge.Add(make_row(1, "stale", false, 1, false, PAIMON_KIND_UPDATE_AFTER));
  auto kept = merge.Result();
  ASSERT_TRUE(kept.has_value());
  ASSERT_FALSE(kept->GetTuple()->IsNull(v_slot->null_indicator_offset()));
  const StringValue* kept_v =
      kept->GetTuple()->GetStringSlot(v_slot->tuple_offset());
  EXPECT_EQ("new", string(kept_v->Ptr(), kept_v->Len()));
  EXPECT_EQ(2, *reinterpret_cast<const int64_t*>(
      kept->GetTuple()->GetSlot(sg_slot->tuple_offset())));

  merge.Reset();
  merge.Add(make_row(1, "old", false, 1, false, PAIMON_KIND_INSERT));
  merge.Add(make_row(1, "nope", false, 0, true, PAIMON_KIND_UPDATE_AFTER));
  auto skipped = merge.Result();
  ASSERT_TRUE(skipped.has_value());
  const StringValue* skipped_v =
      skipped->GetTuple()->GetStringSlot(v_slot->tuple_offset());
  EXPECT_EQ("old", string(skipped_v->Ptr(), skipped_v->Len()));

  merge.Reset();
  merge.Add(make_row(1, "old", false, 1, false, PAIMON_KIND_INSERT));
  merge.Add(make_row(1, "gone", false, 3, false, PAIMON_KIND_UPDATE_BEFORE));
  auto retracted = merge.Result();
  ASSERT_TRUE(retracted.has_value());
  EXPECT_TRUE(retracted->GetTuple()->IsNull(v_slot->null_indicator_offset()));
  EXPECT_EQ(3, *reinterpret_cast<const int64_t*>(
      retracted->GetTuple()->GetSlot(sg_slot->tuple_offset())));
}

} // namespace impala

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

} // namespace impala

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

TEST(PaimonAggregationMergeFunctionTest, SumInserts) {
  PaimonAggregationMergeFunction merge;
  merge.Reset();
  merge.Add(Kv(1, 1, PAIMON_KIND_INSERT, "10"));
  merge.Add(Kv(1, 2, PAIMON_KIND_UPDATE_AFTER, "5"));
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ("15", r->value);
  EXPECT_EQ(PAIMON_KIND_INSERT, r->value_kind);
  EXPECT_EQ(1, KeyOf(*r));
}

TEST(PaimonAggregationMergeFunctionTest, SumRetractAndNull) {
  PaimonAggregationMergeFunction merge;
  merge.Reset();
  merge.Add(Kv(1, 1, PAIMON_KIND_INSERT, "10"));
  merge.Add(Kv(1, 2, PAIMON_KIND_DELETE, "3"));
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ("7", r->value);

  merge.Reset();
  merge.Add(Kv(1, 1, PAIMON_KIND_INSERT, "10"));
  // Empty text stands in for NULL. Sum keeps the accumulator.
  merge.Add(Kv(1, 2, PAIMON_KIND_UPDATE_AFTER, ""));
  r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ("10", r->value);

  merge.Reset();
  merge.Add(Kv(1, 1, PAIMON_KIND_UPDATE_BEFORE, "4"));
  r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ("-4", r->value);
}

TEST(PaimonAggregationMergeFunctionTest, RemoveRecordOnDelete) {
  PaimonAggregationMergeFunction merge(
      nullptr, {}, /* remove_record_on_delete */ true, nullptr);
  merge.Reset();
  merge.Add(Kv(1, 1, PAIMON_KIND_INSERT, "10"));
  merge.Add(Kv(1, 2, PAIMON_KIND_DELETE, "10"));
  EXPECT_FALSE(merge.Result().has_value());
}

TEST(PaimonAggregationMergeFunctionTest, MergeRunsSumNumericKeys) {
  // Int 2 sorts before int 10. A deletion vector would have dropped key 2's
  // stale file before this merge; both surviving versions are summed.
  vector<PaimonKeyValue> run_a = {
      Kv(2, 1, PAIMON_KIND_INSERT, "10"),
      Kv(10, 1, PAIMON_KIND_INSERT, "1"),
  };
  vector<PaimonKeyValue> run_b = {
      Kv(2, 5, PAIMON_KIND_UPDATE_AFTER, "5"),
      Kv(10, 4, PAIMON_KIND_DELETE, "1"),
  };
  vector<PaimonKeyValue> out =
      PaimonAggregationMergeFunction::MergeSortedRunsForTest({run_a, run_b});
  ASSERT_EQ(2, out.size());
  EXPECT_EQ(2, KeyOf(out[0]));
  EXPECT_EQ("15", out[0].value);
  EXPECT_EQ(10, KeyOf(out[1]));
  EXPECT_EQ("0", out[1].value);
}

TEST(PaimonAggregationMergeFunctionTest, ParseKinds) {
  PaimonAggKind kind;
  ASSERT_TRUE(ParsePaimonAggKind("sum", &kind));
  EXPECT_EQ(PaimonAggKind::SUM_BIGINT, kind);
  ASSERT_TRUE(ParsePaimonAggKind("last_non_null_value", &kind));
  EXPECT_EQ(PaimonAggKind::LAST_NON_NULL, kind);
  ASSERT_TRUE(ParsePaimonAggKind("last_non_null", &kind));
  EXPECT_EQ(PaimonAggKind::LAST_NON_NULL, kind);
  ASSERT_TRUE(ParsePaimonAggKind("last_value", &kind));
  EXPECT_EQ(PaimonAggKind::LAST_VALUE, kind);
  ASSERT_TRUE(ParsePaimonAggKind("primary_key", &kind));
  EXPECT_EQ(PaimonAggKind::PRIMARY_KEY, kind);
  EXPECT_FALSE(ParsePaimonAggKind("listagg", &kind));
  EXPECT_FALSE(ParsePaimonAggKind("min", &kind));
}

} // namespace impala

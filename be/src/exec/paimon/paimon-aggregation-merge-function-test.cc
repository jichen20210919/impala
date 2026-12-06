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

} // namespace

TEST(PaimonAggregationMergeFunctionTest, SumInserts) {
  PaimonAggregationMergeFunction merge;
  merge.Reset();
  merge.Add(Kv("1", 1, PAIMON_KIND_INSERT, "10"));
  merge.Add(Kv("1", 2, PAIMON_KIND_UPDATE_AFTER, "5"));
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ(r->value, "15");
  EXPECT_EQ(r->value_kind, PAIMON_KIND_INSERT);
}

TEST(PaimonAggregationMergeFunctionTest, SumRetractDelete) {
  PaimonAggregationMergeFunction merge;
  merge.Reset();
  merge.Add(Kv("1", 1, PAIMON_KIND_INSERT, "10"));
  merge.Add(Kv("1", 2, PAIMON_KIND_DELETE, "3"));
  auto r = merge.Result();
  ASSERT_TRUE(r.has_value());
  EXPECT_EQ(r->value, "7");
}

TEST(PaimonAggregationMergeFunctionTest, RemoveRecordOnDelete) {
  PaimonAggregationMergeFunction merge(
      nullptr, {}, /* remove_record_on_delete */ true, nullptr);
  merge.Reset();
  merge.Add(Kv("1", 1, PAIMON_KIND_INSERT, "10"));
  merge.Add(Kv("1", 2, PAIMON_KIND_DELETE, "10"));
  EXPECT_FALSE(merge.Result().has_value());
}

TEST(PaimonAggregationMergeFunctionTest, MergeRunsSumsAcrossFiles) {
  vector<PaimonKeyValue> run_a = {
      Kv("1", 1, PAIMON_KIND_INSERT, "10", 0),
      Kv("2", 1, PAIMON_KIND_INSERT, "1", 1, /* deleted */ true),
  };
  vector<PaimonKeyValue> run_b = {
      Kv("1", 5, PAIMON_KIND_UPDATE_AFTER, "5", 0),
  };
  auto out = PaimonAggregationMergeFunction::MergeSortedRunsForTest({run_a, run_b});
  ASSERT_EQ(out.size(), 1);
  EXPECT_EQ(out[0].key, "1");
  EXPECT_EQ(out[0].value, "15");
}

TEST(PaimonAggregationMergeFunctionTest, ParseKinds) {
  EXPECT_EQ(ParsePaimonAggKind("sum"), PaimonAggKind::SUM_BIGINT);
  EXPECT_EQ(ParsePaimonAggKind("last_non_null_value"), PaimonAggKind::LAST_NON_NULL);
  EXPECT_EQ(ParsePaimonAggKind("last_value"), PaimonAggKind::LAST_VALUE);
  EXPECT_EQ(ParsePaimonAggKind("primary_key"), PaimonAggKind::PRIMARY_KEY);
}

} // namespace impala

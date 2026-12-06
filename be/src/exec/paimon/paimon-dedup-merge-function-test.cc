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

#include "exec/paimon/paimon-dedup-merge-function.h"
#include "exec/paimon/paimon-key-comparator.h"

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

TEST(PaimonKeyComparatorTest, OrdersByKeyThenSequence) {
  PaimonKeyComparator cmp;
  EXPECT_LT(cmp.Compare(Kv("a", 1, PAIMON_KIND_INSERT, "x"),
      Kv("b", 0, PAIMON_KIND_INSERT, "y")), 0);
  EXPECT_LT(cmp.Compare(Kv("a", 1, PAIMON_KIND_INSERT, "x"),
      Kv("a", 2, PAIMON_KIND_INSERT, "y")), 0);
  EXPECT_EQ(cmp.CompareKeys(Kv("a", 9, PAIMON_KIND_DELETE, ""),
      Kv("a", 1, PAIMON_KIND_INSERT, "x")), 0);
}

TEST(PaimonDedupMergeFunctionTest, InsertUpdateDelete) {
  PaimonDedupMergeFunction merge;
  merge.Reset();
  merge.Add(Kv("1", 1, PAIMON_KIND_INSERT, "a"));
  merge.Add(Kv("1", 2, PAIMON_KIND_UPDATE_AFTER, "b"));
  auto mid = merge.Result();
  ASSERT_TRUE(mid.has_value());
  EXPECT_EQ(mid->value, "b");
  merge.Add(Kv("1", 3, PAIMON_KIND_DELETE, ""));
  EXPECT_FALSE(merge.Result().has_value());
}

TEST(PaimonDedupMergeFunctionTest, MergeRunsSkipsPhysicallyDeletedBeforeDedup) {
  // Design-doc example: key1 deleted logically; key2 updated; DV removes a stale
  // version of key2 before merge so it cannot influence the result.
  vector<PaimonKeyValue> run_a = {
      Kv("1", 1, PAIMON_KIND_INSERT, "old1", 0),
      Kv("2", 1, PAIMON_KIND_INSERT, "stale2", 1, /* deleted */ true),
      Kv("3", 1, PAIMON_KIND_INSERT, "v3", 2),
  };
  vector<PaimonKeyValue> run_b = {
      Kv("1", 10, PAIMON_KIND_DELETE, "", 0),
      Kv("2", 7, PAIMON_KIND_UPDATE_AFTER, "new2", 1),
  };
  auto out = PaimonDedupMergeFunction::MergeSortedRuns({run_a, run_b});
  ASSERT_EQ(out.size(), 2);
  EXPECT_EQ(out[0].key, "2");
  EXPECT_EQ(out[0].value, "new2");
  EXPECT_EQ(out[1].key, "3");
  EXPECT_EQ(out[1].value, "v3");
}

} // namespace impala

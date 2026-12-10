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

} // namespace

TEST(PaimonDedupMergeFunctionTest, LastVersionWinsUnlessDelete) {
  PaimonDedupMergeFunction merge;
  merge.Reset();
  merge.Add(Kv(2, 1, PAIMON_KIND_INSERT, "old"));
  merge.Add(Kv(2, 2, PAIMON_KIND_UPDATE_AFTER, "new"));
  ASSERT_TRUE(merge.Result().has_value());
  EXPECT_EQ("new", merge.Result()->value);
  merge.Add(Kv(2, 3, PAIMON_KIND_DELETE, ""));
  EXPECT_FALSE(merge.Result().has_value());
}

TEST(PaimonDedupMergeFunctionTest, MergeRunsUseNumericKeyOrder) {
  // Int 2 sorts before int 10. Printed forms "10" and "2" would not.
  vector<PaimonKeyValue> run_a = {
      Kv(2, 1, PAIMON_KIND_INSERT, "old2"),
      Kv(10, 1, PAIMON_KIND_INSERT, "ten"),
  };
  vector<PaimonKeyValue> run_b = {
      Kv(2, 4, PAIMON_KIND_DELETE, ""),
      Kv(10, 3, PAIMON_KIND_UPDATE_AFTER, "ten-new"),
  };
  vector<PaimonKeyValue> out =
      PaimonDedupMergeFunction::MergeSortedRuns({run_a, run_b});
  ASSERT_EQ(1, out.size());
  EXPECT_EQ("ten-new", out[0].value);
  EXPECT_EQ(10, *reinterpret_cast<const int32_t*>(out[0].key_fields[0].bytes.data()));
}

} // namespace impala

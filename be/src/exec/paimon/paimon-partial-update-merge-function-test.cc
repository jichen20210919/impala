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

} // namespace impala

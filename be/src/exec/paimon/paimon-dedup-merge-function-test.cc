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
#include "exec/paimon/paimon-run-reader.h"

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

TEST(PaimonDedupMergeFunctionTest, DeletedPhysicalVersionNeverReachesMerge) {
  // A deletion vector drops the stale key=2 at file_position 1 before merge.
  // Only the later UPDATE_AFTER from the second run remains for that key.
  PaimonRunMetadata left_meta;
  left_meta.path = "bucket-0/a.parquet";
  left_meta.has_deletion_vector = true;
  PaimonRunMetadata right_meta;
  right_meta.path = "bucket-0/b.parquet";

  vector<PaimonKeyValue> left_rows = {
      Kv(1, 1, PAIMON_KIND_INSERT, "old1"),
      Kv(2, 1, PAIMON_KIND_INSERT, "stale2"),
      Kv(3, 1, PAIMON_KIND_INSERT, "v3"),
  };
  left_rows[0].file_position = 0;
  left_rows[1].file_position = 1;
  left_rows[2].file_position = 2;
  vector<PaimonKeyValue> right_rows = {
      Kv(2, 7, PAIMON_KIND_UPDATE_AFTER, "new2"),
  };
  right_rows[0].file_position = 0;

  PaimonMemoryRunReader left(left_meta, std::move(left_rows), {1});
  PaimonMemoryRunReader right(right_meta, std::move(right_rows));
  ASSERT_OK(left.Open(nullptr));
  ASSERT_OK(right.Open(nullptr));

  PaimonKeyValueBatch left_batch;
  PaimonKeyValueBatch right_batch;
  bool left_eos = false;
  bool right_eos = false;
  ASSERT_OK(left.Next(&left_batch, &left_eos));
  ASSERT_OK(right.Next(&right_batch, &right_eos));
  EXPECT_TRUE(left_eos);
  EXPECT_TRUE(right_eos);
  ASSERT_EQ(2, left_batch.rows.size());
  EXPECT_EQ(0, left_batch.rows[0].file_position);
  EXPECT_EQ(2, left_batch.rows[1].file_position);

  vector<PaimonKeyValue> out = PaimonDedupMergeFunction::MergeSortedRuns(
      {left_batch.rows, right_batch.rows});
  ASSERT_EQ(3, out.size());
  EXPECT_EQ("old1", out[0].value);
  EXPECT_EQ("new2", out[1].value);
  EXPECT_EQ("v3", out[2].value);
  left.Close(nullptr);
  right.Close(nullptr);
}

} // namespace impala

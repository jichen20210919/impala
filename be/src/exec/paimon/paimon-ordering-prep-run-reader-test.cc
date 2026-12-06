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

#include "exec/paimon/paimon-mor-merger.h"
#include "exec/paimon/paimon-ordering-prep-run-reader.h"
#include "exec/paimon/paimon-run-reader.h"

#include <vector>

#include "testutil/gtest-util.h"

#include "common/names.h"

namespace impala {

namespace {

PaimonKeyValue Kv(const string& key, int64_t seq, int8_t kind, const string& value) {
  PaimonKeyValue kv;
  kv.key = key;
  kv.sequence = seq;
  kv.value_kind = kind;
  kv.value = value;
  return kv;
}

unique_ptr<PaimonMemoryRunReader> MakeReader(vector<PaimonKeyValue> rows) {
  PaimonRunMetadata meta;
  meta.path = "mem-ordering";
  meta.file_format = "parquet";
  meta.level = 0;
  return make_unique<PaimonMemoryRunReader>(std::move(meta), std::move(rows));
}

} // namespace

TEST(PaimonOrderingPrepRunReaderTest, SortsUnorderedChild) {
  auto child = MakeReader({
      Kv("2", 1, PAIMON_KIND_INSERT, "b"),
      Kv("1", 1, PAIMON_KIND_INSERT, "a"),
      Kv("1", 5, PAIMON_KIND_UPDATE_AFTER, "a2"),
  });
  PaimonOrderingPrepRunReader prep(std::move(child));
  ASSERT_OK(prep.Open(nullptr));
  EXPECT_TRUE(prep.did_sort());

  PaimonKeyValueBatch batch;
  bool eos = false;
  ASSERT_OK(prep.Next(&batch, &eos));
  EXPECT_TRUE(eos);
  ASSERT_EQ(batch.rows.size(), 3);
  EXPECT_EQ(batch.rows[0].key, "1");
  EXPECT_EQ(batch.rows[0].sequence, 1);
  EXPECT_EQ(batch.rows[1].key, "1");
  EXPECT_EQ(batch.rows[1].sequence, 5);
  EXPECT_EQ(batch.rows[2].key, "2");
  prep.Close(nullptr);
}

TEST(PaimonOrderingPrepRunReaderTest, SkipsSortWhenAlreadyOrdered) {
  auto child = MakeReader({
      Kv("1", 1, PAIMON_KIND_INSERT, "a"),
      Kv("2", 1, PAIMON_KIND_INSERT, "b"),
  });
  PaimonOrderingPrepRunReader prep(std::move(child));
  ASSERT_OK(prep.Open(nullptr));
  EXPECT_FALSE(prep.did_sort());
  prep.Close(nullptr);
}

TEST(PaimonOrderingPrepRunReaderTest, FailsClosedWhenOverMemLimit) {
  auto child = MakeReader({
      Kv("1", 1, PAIMON_KIND_INSERT, "aaaaaaaa"),
      Kv("2", 1, PAIMON_KIND_INSERT, "bbbbbbbb"),
  });
  // Tiny limit forces fail-closed instead of silent disk spill.
  PaimonOrderingPrepRunReader prep(std::move(child), /*max_bytes=*/32);
  Status st = prep.Open(nullptr);
  EXPECT_FALSE(st.ok());
  EXPECT_TRUE(st.GetDetail().find("disk spill") != string::npos);
  prep.Close(nullptr);
}

TEST(PaimonOrderingPrepRunReaderTest, MergerRejectsOutOfOrderRun) {
  vector<unique_ptr<PaimonRunReader>> readers;
  readers.push_back(MakeReader({
      Kv("2", 1, PAIMON_KIND_INSERT, "b"),
      Kv("1", 1, PAIMON_KIND_INSERT, "a"),
  }));
  for (auto& r : readers) ASSERT_OK(r->Open(nullptr));
  PaimonMorMerger merger;
  ASSERT_OK(merger.Init(std::move(readers)));
  PaimonKeyValue out;
  bool eos = false;
  Status st = merger.GetNext(&out, &eos);
  EXPECT_FALSE(st.ok());
  EXPECT_TRUE(st.GetDetail().find("not ordered") != string::npos);
  merger.Close(nullptr);
}

TEST(PaimonOrderingPrepRunReaderTest, PrepThenMergeDedups) {
  auto child = MakeReader({
      Kv("1", 5, PAIMON_KIND_UPDATE_AFTER, "new"),
      Kv("1", 1, PAIMON_KIND_INSERT, "old"),
      Kv("2", 1, PAIMON_KIND_INSERT, "v2"),
  });
  vector<unique_ptr<PaimonRunReader>> readers;
  readers.push_back(make_unique<PaimonOrderingPrepRunReader>(std::move(child)));
  for (auto& r : readers) ASSERT_OK(r->Open(nullptr));
  PaimonMorMerger merger;
  ASSERT_OK(merger.Init(std::move(readers)));
  EXPECT_TRUE(merger.single_run());

  vector<PaimonKeyValue> out;
  while (true) {
    PaimonKeyValue kv;
    bool eos = false;
    ASSERT_OK(merger.GetNext(&kv, &eos));
    if (eos) break;
    out.push_back(std::move(kv));
  }
  ASSERT_EQ(out.size(), 2);
  EXPECT_EQ(out[0].key, "1");
  EXPECT_EQ(out[0].value, "new");
  EXPECT_EQ(out[1].key, "2");
  merger.Close(nullptr);
}

} // namespace impala

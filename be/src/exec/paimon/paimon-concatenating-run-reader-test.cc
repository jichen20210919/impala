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

#include "exec/paimon/paimon-concatenating-run-reader.h"
#include "exec/paimon/paimon-mor-merger.h"
#include "exec/paimon/paimon-run-reader.h"

#include <vector>

#include <gutil/strings/substitute.h>

#include "testutil/gtest-util.h"

#include "common/names.h"

namespace impala {

namespace {

PaimonKeyValue Kv(const string& key, int64_t seq, int8_t kind, const string& value,
    int64_t pos = -1) {
  PaimonKeyValue kv;
  kv.key = key;
  kv.sequence = seq;
  kv.value_kind = kind;
  kv.value = value;
  kv.file_position = pos;
  return kv;
}

unique_ptr<PaimonMemoryRunReader> MakeReader(vector<PaimonKeyValue> rows,
    int32_t level, int32_t file_index) {
  PaimonRunMetadata meta;
  meta.path = Substitute("mem-l$0-i$1", level, file_index);
  meta.file_format = "parquet";
  meta.level = level;
  meta.file_index = file_index;
  return make_unique<PaimonMemoryRunReader>(std::move(meta), std::move(rows));
}

} // namespace

TEST(PaimonConcatenatingRunReaderTest, StreamsNonOverlappingChildren) {
  vector<unique_ptr<PaimonRunReader>> children;
  children.push_back(MakeReader({
      Kv("1", 1, PAIMON_KIND_INSERT, "a", 0),
      Kv("2", 1, PAIMON_KIND_INSERT, "b", 1),
  }, /*level=*/1, /*file_index=*/0));
  children.push_back(MakeReader({
      Kv("3", 1, PAIMON_KIND_INSERT, "c", 0),
  }, /*level=*/1, /*file_index=*/1));
  PaimonConcatenatingRunReader concat(std::move(children));
  ASSERT_OK(concat.Open(nullptr));

  vector<string> keys;
  while (true) {
    PaimonKeyValueBatch batch;
    bool eos = false;
    ASSERT_OK(concat.Next(&batch, &eos));
    for (const PaimonKeyValue& kv : batch.rows) keys.push_back(kv.key);
    if (eos) break;
  }
  ASSERT_EQ(keys.size(), 3);
  EXPECT_EQ(keys[0], "1");
  EXPECT_EQ(keys[1], "2");
  EXPECT_EQ(keys[2], "3");
  concat.Close(nullptr);
}

TEST(PaimonConcatenatingRunReaderTest, GroupsLevelAboveZero) {
  vector<unique_ptr<PaimonRunReader>> files;
  // Interleaved discovery order: L1, L0, L1, L2, L2. file_index orders sections.
  files.push_back(MakeReader({Kv("a", 1, PAIMON_KIND_INSERT, "1", 0)}, 1, 0));
  files.push_back(MakeReader({Kv("x", 1, PAIMON_KIND_INSERT, "0", 0)}, 0, 0));
  files.push_back(MakeReader({Kv("b", 1, PAIMON_KIND_INSERT, "2", 0)}, 1, 1));
  files.push_back(MakeReader({Kv("c", 1, PAIMON_KIND_INSERT, "3", 0)}, 2, 0));
  files.push_back(MakeReader({Kv("d", 1, PAIMON_KIND_INSERT, "4", 0)}, 2, 1));

  vector<unique_ptr<PaimonRunReader>> grouped;
  int64_t concatenated =
      GroupNonOverlappingSortedSections(std::move(files), &grouped);
  // Two L1 + two L2 files absorbed into concatenating sections.
  EXPECT_EQ(concatenated, 4);
  // L1 section, L2 section, L0 overlapping run.
  ASSERT_EQ(grouped.size(), 3);

  for (unique_ptr<PaimonRunReader>& r : grouped) ASSERT_OK(r->Open(nullptr));
  PaimonMorMerger merger;
  ASSERT_OK(merger.Init(std::move(grouped)));
  // Three logical runs still need the heap (L0 + two sections).
  EXPECT_FALSE(merger.single_run());

  vector<string> keys;
  while (true) {
    PaimonKeyValue kv;
    bool eos = false;
    ASSERT_OK(merger.GetNext(&kv, &eos));
    if (eos) break;
    keys.push_back(kv.key);
  }
  ASSERT_EQ(keys.size(), 5);
  EXPECT_EQ(keys[0], "a");
  EXPECT_EQ(keys[1], "b");
  EXPECT_EQ(keys[2], "c");
  EXPECT_EQ(keys[3], "d");
  EXPECT_EQ(keys[4], "x");
  merger.Close(nullptr);
}

TEST(PaimonConcatenatingRunReaderTest, HigherLevelOnlyBecomesSingleRun) {
  // Non-overlapping L1 sections: versions for key1 stay in the first file.
  vector<unique_ptr<PaimonRunReader>> files;
  files.push_back(MakeReader({
      Kv("1", 1, PAIMON_KIND_INSERT, "old", 0),
      Kv("1", 5, PAIMON_KIND_UPDATE_AFTER, "new", 1),
  }, 1, 0));
  files.push_back(MakeReader({
      Kv("2", 1, PAIMON_KIND_INSERT, "v2", 0),
  }, 1, 1));

  vector<unique_ptr<PaimonRunReader>> grouped;
  EXPECT_EQ(GroupNonOverlappingSortedSections(std::move(files), &grouped), 2);
  ASSERT_EQ(grouped.size(), 1);
  ASSERT_OK(grouped[0]->Open(nullptr));

  PaimonMorMerger merger;
  ASSERT_OK(merger.Init(std::move(grouped)));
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

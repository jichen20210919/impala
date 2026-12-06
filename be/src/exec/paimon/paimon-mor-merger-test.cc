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

#include "exec/paimon/paimon-deletion-vector.h"
#include "exec/paimon/paimon-mor-merger.h"
#include "exec/paimon/paimon-run-reader.h"

#include <cstdint>
#include <initializer_list>
#include <vector>

#include <paimon/memory/memory_pool.h>
#include <zlib.h>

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
    unique_ptr<PaimonDeletionBitmap> dv = nullptr) {
  PaimonRunMetadata meta;
  meta.path = "mem";
  meta.file_format = "parquet";
  return make_unique<PaimonMemoryRunReader>(std::move(meta), std::move(rows),
      std::move(dv));
}

void AppendBe32(vector<uint8_t>* out, int32_t value) {
  uint32_t bits = static_cast<uint32_t>(value);
  out->push_back(static_cast<uint8_t>(bits >> 24));
  out->push_back(static_cast<uint8_t>(bits >> 16));
  out->push_back(static_cast<uint8_t>(bits >> 8));
  out->push_back(static_cast<uint8_t>(bits));
}

uint32_t JavaCrc32(const uint8_t* data, size_t len) {
  uLong crc = crc32(0L, Z_NULL, 0);
  if (len > 0) {
    crc = crc32(crc, reinterpret_cast<const Bytef*>(data), static_cast<uInt>(len));
  }
  return static_cast<uint32_t>(crc);
}

unique_ptr<PaimonDeletionBitmap> BitmapDeleting(
    std::initializer_list<int32_t> positions) {
  vector<int32_t> values(positions.begin(), positions.end());
  paimon::RoaringBitmap32 roaring = paimon::RoaringBitmap32::From(values);
  std::shared_ptr<paimon::MemoryPool> pool = paimon::GetDefaultPool();
  auto bytes = roaring.Serialize(pool.get());
  DCHECK(bytes != nullptr);
  vector<uint8_t> body;
  AppendBe32(&body, PAIMON_DV_BITMAP32_MAGIC);
  body.insert(body.end(), bytes->data(), bytes->data() + bytes->size());
  vector<uint8_t> frame;
  AppendBe32(&frame, static_cast<int32_t>(body.size()));
  frame.insert(frame.end(), body.begin(), body.end());
  AppendBe32(&frame, static_cast<int32_t>(JavaCrc32(body.data(), body.size())));
  auto bitmap = make_unique<PaimonDeletionBitmap>();
  Status st = LoadPaimonDeletionVector(frame.data(), frame.size(), bitmap.get());
  DCHECK(st.ok()) << st.GetDetail();
  return bitmap;
}

} // namespace

TEST(PaimonMorMergerTest, StreamingDedupAcrossRuns) {
  vector<unique_ptr<PaimonRunReader>> readers;
  readers.push_back(MakeReader({
      Kv("1", 1, PAIMON_KIND_INSERT, "old1", 0),
      Kv("2", 1, PAIMON_KIND_INSERT, "v2", 1),
      Kv("3", 1, PAIMON_KIND_INSERT, "v3", 2),
  }));
  readers.push_back(MakeReader({
      Kv("1", 10, PAIMON_KIND_DELETE, "", 0),
      Kv("2", 7, PAIMON_KIND_UPDATE_AFTER, "new2", 1),
  }));
  for (auto& r : readers) ASSERT_OK(r->Open(nullptr));

  PaimonMorMerger merger;
  ASSERT_OK(merger.Init(std::move(readers)));
  EXPECT_FALSE(merger.single_run());

  vector<PaimonKeyValue> out;
  while (true) {
    PaimonKeyValue kv;
    bool eos = false;
    ASSERT_OK(merger.GetNext(&kv, &eos));
    if (eos) break;
    out.push_back(std::move(kv));
  }
  ASSERT_EQ(out.size(), 2);
  EXPECT_EQ(out[0].key, "2");
  EXPECT_EQ(out[0].value, "new2");
  EXPECT_EQ(out[1].key, "3");
  EXPECT_EQ(out[1].value, "v3");
  merger.Close(nullptr);
}

TEST(PaimonMorMergerTest, SingleRunFastPathDedups) {
  vector<unique_ptr<PaimonRunReader>> readers;
  readers.push_back(MakeReader({
      Kv("1", 1, PAIMON_KIND_INSERT, "old", 0),
      Kv("1", 5, PAIMON_KIND_UPDATE_AFTER, "new", 1),
      Kv("2", 1, PAIMON_KIND_INSERT, "v2", 2),
      Kv("2", 2, PAIMON_KIND_DELETE, "", 3),
  }));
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
  ASSERT_EQ(out.size(), 1);
  EXPECT_EQ(out[0].key, "1");
  EXPECT_EQ(out[0].value, "new");
  merger.Close(nullptr);
}

TEST(PaimonMorMergerTest, BorrowedTupleSurvivesSingleRunDedup) {
  // Simulate columnar-run-reader borrow: tuple bytes live outside KeyValue.
  string owned_a(8, '\x1');
  string owned_b(8, '\x2');
  PaimonKeyValue a = Kv("1", 1, PAIMON_KIND_INSERT, "old", 0);
  a.SetBorrowedTuple(reinterpret_cast<const Tuple*>(owned_a.data()), 8);
  PaimonKeyValue b = Kv("1", 2, PAIMON_KIND_UPDATE_AFTER, "new", 1);
  b.SetBorrowedTuple(reinterpret_cast<const Tuple*>(owned_b.data()), 8);

  vector<unique_ptr<PaimonRunReader>> readers;
  readers.push_back(MakeReader({a, b}));
  for (auto& r : readers) ASSERT_OK(r->Open(nullptr));

  PaimonMorMerger merger;
  ASSERT_OK(merger.Init(std::move(readers)));
  EXPECT_TRUE(merger.single_run());

  PaimonKeyValue out;
  bool eos = false;
  ASSERT_OK(merger.GetNext(&out, &eos));
  EXPECT_FALSE(eos);
  EXPECT_EQ(out.key, "1");
  EXPECT_EQ(out.value, "new");
  ASSERT_TRUE(out.HasTuple());
  EXPECT_EQ(out.GetTuple(), reinterpret_cast<const Tuple*>(owned_b.data()));
  ASSERT_OK(merger.GetNext(&out, &eos));
  EXPECT_TRUE(eos);
  merger.Close(nullptr);
}

TEST(PaimonMorMergerTest, EmptyReadersIsSingleRunEos) {
  PaimonMorMerger merger;
  ASSERT_OK(merger.Init({}));
  EXPECT_TRUE(merger.single_run());
  PaimonKeyValue kv;
  bool eos = false;
  ASSERT_OK(merger.GetNext(&kv, &eos));
  EXPECT_TRUE(eos);
  merger.Close(nullptr);
}

TEST(PaimonMorMergerTest, DvBeforeMergeSkipsPositions) {
  // DV removes stale key2 at file_position 1 before merge; run B still supplies new2.
  vector<unique_ptr<PaimonRunReader>> readers;
  readers.push_back(MakeReader({
      Kv("1", 1, PAIMON_KIND_INSERT, "old1", 0),
      Kv("2", 1, PAIMON_KIND_INSERT, "stale2", 1),
      Kv("3", 1, PAIMON_KIND_INSERT, "v3", 2),
  }, BitmapDeleting({1})));
  readers.push_back(MakeReader({
      Kv("2", 7, PAIMON_KIND_UPDATE_AFTER, "new2", 0),
  }));
  for (auto& r : readers) ASSERT_OK(r->Open(nullptr));

  PaimonMorMerger merger;
  ASSERT_OK(merger.Init(std::move(readers)));
  vector<PaimonKeyValue> out;
  while (true) {
    PaimonKeyValue kv;
    bool eos = false;
    ASSERT_OK(merger.GetNext(&kv, &eos));
    if (eos) break;
    out.push_back(std::move(kv));
  }
  ASSERT_EQ(out.size(), 3);
  EXPECT_EQ(out[0].key, "1");
  EXPECT_EQ(out[1].key, "2");
  EXPECT_EQ(out[1].value, "new2");
  EXPECT_EQ(out[2].key, "3");
  merger.Close(nullptr);
}

TEST(PaimonMemoryRunReaderTest, SkipsDeletedPositions) {
  auto reader = MakeReader({
      Kv("a", 1, PAIMON_KIND_INSERT, "x", 0),
      Kv("b", 1, PAIMON_KIND_INSERT, "y", 1),
      Kv("c", 1, PAIMON_KIND_INSERT, "z", 2),
  }, BitmapDeleting({1}));
  ASSERT_OK(reader->Open(nullptr));
  PaimonKeyValueBatch batch;
  bool eos = false;
  ASSERT_OK(reader->Next(&batch, &eos));
  EXPECT_TRUE(eos);
  ASSERT_EQ(batch.rows.size(), 2);
  EXPECT_EQ(batch.rows[0].key, "a");
  EXPECT_EQ(batch.rows[1].key, "c");
  reader->Close(nullptr);
}

} // namespace impala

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

#include <cstdint>
#include <vector>

#include <paimon/memory/memory_pool.h>
#include <zlib.h>

#include "runtime/mem-tracker.h"
#include "testutil/gtest-util.h"

#include "common/names.h"

namespace impala {

namespace {

void AppendBe32(vector<uint8_t>* out, int32_t value) {
  uint32_t bits = static_cast<uint32_t>(value);
  out->push_back(static_cast<uint8_t>(bits >> 24));
  out->push_back(static_cast<uint8_t>(bits >> 16));
  out->push_back(static_cast<uint8_t>(bits >> 8));
  out->push_back(static_cast<uint8_t>(bits));
}

void AppendLe32(vector<uint8_t>* out, int32_t value) {
  uint32_t bits = static_cast<uint32_t>(value);
  out->push_back(static_cast<uint8_t>(bits));
  out->push_back(static_cast<uint8_t>(bits >> 8));
  out->push_back(static_cast<uint8_t>(bits >> 16));
  out->push_back(static_cast<uint8_t>(bits >> 24));
}

uint32_t JavaCrc32(const uint8_t* data, size_t len) {
  uLong crc = crc32(0L, Z_NULL, 0);
  if (len > 0) {
    crc = crc32(crc, reinterpret_cast<const Bytef*>(data), static_cast<uInt>(len));
  }
  return static_cast<uint32_t>(crc);
}

/// Java DeletionVector frame: big-endian size, magic, payload, CRC32.
/// Bitmap32 magic is big-endian. Bitmap64 magic is little-endian.
vector<uint8_t> FrameDeletionVector(bool is_bitmap64, const char* payload,
    size_t payload_len) {
  vector<uint8_t> body;
  if (is_bitmap64) {
    AppendLe32(&body, PAIMON_DV_BITMAP64_MAGIC);
  } else {
    AppendBe32(&body, PAIMON_DV_BITMAP32_MAGIC);
  }
  body.insert(body.end(), payload, payload + payload_len);
  vector<uint8_t> frame;
  AppendBe32(&frame, static_cast<int32_t>(body.size()));
  frame.insert(frame.end(), body.begin(), body.end());
  AppendBe32(&frame, static_cast<int32_t>(JavaCrc32(body.data(), body.size())));
  return frame;
}

} // namespace

TEST(PaimonDeletionVectorTest, Bitmap32) {
  paimon::RoaringBitmap32 bitmap = paimon::RoaringBitmap32::From({1, 5, 100});
  std::shared_ptr<paimon::MemoryPool> pool = paimon::GetDefaultPool();
  auto bytes = bitmap.Serialize(pool.get());
  ASSERT_TRUE(bytes != nullptr);
  ASSERT_GT(bytes->size(), 0);

  vector<uint8_t> frame = FrameDeletionVector(
      false, bytes->data(), bytes->size());
  MemTracker tracker;
  PaimonDeletionBitmap decoded;
  ASSERT_OK(LoadPaimonDeletionVector(
      frame.data(), frame.size(), &decoded, &tracker));
  EXPECT_TRUE(decoded.IsLoaded());
  EXPECT_FALSE(decoded.IsBitmap64());
  EXPECT_FALSE(decoded.IsEmpty());
  EXPECT_EQ(3, decoded.Cardinality());
  EXPECT_GT(decoded.TrackedBytes(), 0);
  EXPECT_EQ(decoded.TrackedBytes(), tracker.consumption());
  EXPECT_TRUE(decoded.Contains(1));
  EXPECT_TRUE(decoded.Contains(5));
  EXPECT_TRUE(decoded.Contains(100));
  EXPECT_FALSE(decoded.Contains(2));
  EXPECT_FALSE(decoded.Contains(0));
  const int64_t above32 = static_cast<int64_t>(paimon::RoaringBitmap32::MAX_VALUE) + 1;
  EXPECT_FALSE(decoded.Contains(above32));
  EXPECT_EQ(1, decoded.EqualOrLarger(0));
  EXPECT_EQ(1, decoded.EqualOrLarger(1));
  EXPECT_EQ(5, decoded.EqualOrLarger(2));
  EXPECT_EQ(100, decoded.EqualOrLarger(100));
  EXPECT_EQ(PaimonDeletionBitmap::NO_POSITION, decoded.EqualOrLarger(101));
  EXPECT_EQ(PaimonDeletionBitmap::NO_POSITION, decoded.EqualOrLarger(above32));

  // DeletionFile.length() is the size field. Extra trailing bytes are ignored.
  vector<uint8_t> padded = frame;
  padded.insert(padded.end(), 16, 0xab);
  ASSERT_OK(LoadPaimonDeletionVector(padded.data(), padded.size(),
      static_cast<int64_t>(frame.size() - 8), &decoded));
  EXPECT_TRUE(decoded.Contains(5));
  EXPECT_EQ(0, tracker.consumption());
  EXPECT_FALSE(LoadPaimonDeletionVector(
      frame.data(), frame.size(), static_cast<int64_t>(frame.size()), &decoded).ok());
  EXPECT_TRUE(decoded.IsLoaded());
  EXPECT_TRUE(decoded.Contains(5));
}

TEST(PaimonDeletionVectorTest, Bitmap64) {
  const int64_t high = (static_cast<int64_t>(1) << 32) + 7;
  paimon::RoaringBitmap64 bitmap = paimon::RoaringBitmap64::From({3, high});
  std::shared_ptr<paimon::MemoryPool> pool = paimon::GetDefaultPool();
  auto bytes = bitmap.Serialize(pool.get());
  ASSERT_TRUE(bytes != nullptr);
  ASSERT_GT(bytes->size(), 0);

  vector<uint8_t> frame = FrameDeletionVector(true, bytes->data(), bytes->size());
  PaimonDeletionBitmap decoded;
  ASSERT_OK(LoadPaimonDeletionVector(frame.data(), frame.size(), &decoded));
  EXPECT_TRUE(decoded.IsLoaded());
  EXPECT_TRUE(decoded.IsBitmap64());
  EXPECT_EQ(2, decoded.Cardinality());
  EXPECT_TRUE(decoded.Contains(3));
  EXPECT_TRUE(decoded.Contains(high));
  EXPECT_FALSE(decoded.Contains(4));
  EXPECT_FALSE(decoded.Contains(high + 1));
  EXPECT_EQ(3, decoded.EqualOrLarger(0));
  EXPECT_EQ(high, decoded.EqualOrLarger(4));
  EXPECT_EQ(high, decoded.EqualOrLarger(static_cast<int64_t>(1) << 32));
  EXPECT_EQ(PaimonDeletionBitmap::NO_POSITION, decoded.EqualOrLarger(high + 1));

  // DeletionFile.length() is the full frame, so size == length - 8.
  ASSERT_OK(LoadPaimonDeletionVector(
      frame.data(), frame.size(), static_cast<int64_t>(frame.size()), &decoded));
  EXPECT_TRUE(decoded.Contains(high));
  EXPECT_FALSE(LoadPaimonDeletionVector(frame.data(), frame.size(),
      static_cast<int64_t>(frame.size() - 8), &decoded).ok());
  EXPECT_TRUE(decoded.IsLoaded());
  EXPECT_TRUE(decoded.Contains(high));
}

TEST(PaimonDeletionVectorTest, EmptyBitmap32IsLoaded) {
  paimon::RoaringBitmap32 bitmap;
  std::shared_ptr<paimon::MemoryPool> pool = paimon::GetDefaultPool();
  auto bytes = bitmap.Serialize(pool.get());
  ASSERT_TRUE(bytes != nullptr);
  vector<uint8_t> frame = FrameDeletionVector(false, bytes->data(), bytes->size());
  PaimonDeletionBitmap decoded;
  ASSERT_OK(LoadPaimonDeletionVector(frame.data(), frame.size(), &decoded));
  EXPECT_TRUE(decoded.IsLoaded());
  EXPECT_TRUE(decoded.IsEmpty());
  EXPECT_EQ(0, decoded.Cardinality());
  EXPECT_FALSE(decoded.Contains(0));
  EXPECT_EQ(PaimonDeletionBitmap::NO_POSITION, decoded.EqualOrLarger(0));
}

TEST(PaimonDeletionVectorTest, RejectsBadFrame) {
  paimon::RoaringBitmap32 bitmap = paimon::RoaringBitmap32::From({1});
  std::shared_ptr<paimon::MemoryPool> pool = paimon::GetDefaultPool();
  auto bytes = bitmap.Serialize(pool.get());
  ASSERT_TRUE(bytes != nullptr);
  vector<uint8_t> frame = FrameDeletionVector(false, bytes->data(), bytes->size());
  PaimonDeletionBitmap decoded;

  EXPECT_FALSE(LoadPaimonDeletionVector(frame.data(), 4, &decoded).ok());
  EXPECT_FALSE(decoded.IsLoaded());
  EXPECT_FALSE(LoadPaimonDeletionVector(nullptr, frame.size(), &decoded).ok());
  EXPECT_FALSE(decoded.IsLoaded());

  vector<uint8_t> bad_magic = frame;
  bad_magic[4] ^= 0xff;
  EXPECT_FALSE(
      LoadPaimonDeletionVector(bad_magic.data(), bad_magic.size(), &decoded).ok());
  EXPECT_FALSE(decoded.IsLoaded());

  vector<uint8_t> bad_crc = frame;
  bad_crc.back() ^= 0x1;
  EXPECT_FALSE(LoadPaimonDeletionVector(bad_crc.data(), bad_crc.size(), &decoded).ok());
  EXPECT_FALSE(decoded.IsLoaded());

  EXPECT_FALSE(LoadPaimonDeletionVector(
      frame.data(), 8, static_cast<int64_t>(frame.size() - 8), &decoded).ok());
  EXPECT_FALSE(decoded.IsLoaded());

  // A failed load must not replace a previously decoded bitmap with empty.
  ASSERT_OK(LoadPaimonDeletionVector(frame.data(), frame.size(), &decoded));
  EXPECT_TRUE(decoded.Contains(1));
  EXPECT_FALSE(LoadPaimonDeletionVector(nullptr, frame.size(), &decoded).ok());
  EXPECT_TRUE(decoded.IsLoaded());
  EXPECT_TRUE(decoded.Contains(1));
}

TEST(PaimonDeletionVectorTest, ReleasesTrackedMemory) {
  paimon::RoaringBitmap32 bitmap = paimon::RoaringBitmap32::From({1, 2, 3});
  std::shared_ptr<paimon::MemoryPool> pool = paimon::GetDefaultPool();
  auto bytes = bitmap.Serialize(pool.get());
  ASSERT_TRUE(bytes != nullptr);
  vector<uint8_t> frame = FrameDeletionVector(false, bytes->data(), bytes->size());
  MemTracker tracker;
  {
    PaimonDeletionBitmap decoded;
    ASSERT_OK(LoadPaimonDeletionVector(
        frame.data(), frame.size(), &decoded, &tracker));
    EXPECT_GT(tracker.consumption(), 0);
  }
  EXPECT_EQ(0, tracker.consumption());
}

} // namespace impala

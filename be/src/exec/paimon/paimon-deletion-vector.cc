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

#include <zlib.h>

#include <gutil/strings/substitute.h>

#include "runtime/mem-tracker.h"
#include "util/bit-util.h"

namespace impala {

namespace {

/// Java DataInputStream.readInt / DataOutputStream.writeInt.
int32_t ReadBe32(const uint8_t* p) {
  uint32_t value = (static_cast<uint32_t>(p[0]) << 24) |
      (static_cast<uint32_t>(p[1]) << 16) | (static_cast<uint32_t>(p[2]) << 8) |
      static_cast<uint32_t>(p[3]);
  return static_cast<int32_t>(value);
}

/// Java Bitmap64DeletionVector.toLittleEndianInt: byte-swap a big-endian int.
int32_t ToLittleEndianInt(int32_t value) {
  return BitUtil::ByteSwap(value);
}

/// java.util.zip.CRC32, which is zlib's ISO-HDLC CRC-32.
uint32_t JavaCrc32(const uint8_t* data, size_t len) {
  uLong crc = crc32(0L, Z_NULL, 0);
  if (len > 0) {
    crc = crc32(crc, reinterpret_cast<const Bytef*>(data), static_cast<uInt>(len));
  }
  return static_cast<uint32_t>(crc);
}

Status BitmapStatus(const paimon::Status& status) {
  return Status("Paimon deletion vector bitmap: " + status.ToString());
}

} // namespace

PaimonDeletionBitmap::~PaimonDeletionBitmap() {
  ReleaseAccounting();
}

PaimonDeletionBitmap::PaimonDeletionBitmap(PaimonDeletionBitmap&& other) noexcept {
  *this = std::move(other);
}

PaimonDeletionBitmap& PaimonDeletionBitmap::operator=(
    PaimonDeletionBitmap&& other) noexcept {
  if (this == &other) return *this;
  ReleaseAccounting();
  loaded_ = other.loaded_;
  tracker_ = other.tracker_;
  tracked_bytes_ = other.tracked_bytes_;
  bitmap32_ = std::move(other.bitmap32_);
  bitmap64_ = std::move(other.bitmap64_);
  other.loaded_ = false;
  other.tracker_ = nullptr;
  other.tracked_bytes_ = 0;
  return *this;
}

void PaimonDeletionBitmap::Account(MemTracker* tracker, int64_t bytes) {
  if (tracker == nullptr || bytes <= 0) return;
  tracker->Consume(bytes);
  tracker_ = tracker;
  tracked_bytes_ = bytes;
}

void PaimonDeletionBitmap::ReleaseAccounting() {
  if (tracker_ != nullptr && tracked_bytes_ > 0) {
    tracker_->Release(tracked_bytes_);
  }
  tracker_ = nullptr;
  tracked_bytes_ = 0;
}

bool PaimonDeletionBitmap::Contains(int64_t pos) const {
  DCHECK(loaded_);
  if (!loaded_) return false;
  if (bitmap64_) return bitmap64_->Contains(pos);
  if (!bitmap32_ || pos < 0 || pos > paimon::RoaringBitmap32::MAX_VALUE) return false;
  return bitmap32_->Contains(static_cast<int32_t>(pos));
}

int64_t PaimonDeletionBitmap::EqualOrLarger(int64_t pos) const {
  DCHECK(loaded_);
  if (!loaded_) return NO_POSITION;
  if (pos < 0) pos = 0;
  if (bitmap64_) {
    paimon::RoaringBitmap64::Iterator it = bitmap64_->EqualOrLarger(pos);
    if (it == bitmap64_->End()) return NO_POSITION;
    return *it;
  }
  if (!bitmap32_ || pos > paimon::RoaringBitmap32::MAX_VALUE) return NO_POSITION;
  paimon::RoaringBitmap32::Iterator it =
      bitmap32_->EqualOrLarger(static_cast<int32_t>(pos));
  if (it == bitmap32_->End()) return NO_POSITION;
  return static_cast<int64_t>(*it);
}

int64_t PaimonDeletionBitmap::Cardinality() const {
  DCHECK(loaded_);
  if (bitmap64_) return bitmap64_->Cardinality();
  if (bitmap32_) return bitmap32_->Cardinality();
  return 0;
}

bool PaimonDeletionBitmap::IsEmpty() const {
  DCHECK(loaded_);
  if (!loaded_) return false;
  if (bitmap64_) return bitmap64_->IsEmpty();
  if (bitmap32_) return bitmap32_->IsEmpty();
  return false;
}

bool PaimonDeletionBitmap::IsBitmap64() const {
  DCHECK(loaded_);
  return bitmap64_.has_value();
}

Status LoadPaimonDeletionVector(const uint8_t* data, int64_t buf_len,
    int64_t deletion_file_length, PaimonDeletionBitmap* out, MemTracker* tracker) {
  // Missing or truncated input is an error. `out` stays unloaded so a caller
  // cannot treat the failure as an empty deletion vector.
  if (data == nullptr || out == nullptr) {
    return Status("Paimon deletion vector is missing");
  }
  if (buf_len < 8 || deletion_file_length < 4) {
    return Status("Paimon deletion vector is truncated");
  }

  int32_t size = ReadBe32(data);
  if (size < 4) {
    return Status(strings::Substitute(
        "Invalid deletion vector bitmap length: $0, expected at least 4", size));
  }
  int32_t magic = ReadBe32(data + 4);
  const bool is_bitmap32 = magic == PAIMON_DV_BITMAP32_MAGIC;
  const bool is_bitmap64 = ToLittleEndianInt(magic) == PAIMON_DV_BITMAP64_MAGIC;
  if (!is_bitmap32 && !is_bitmap64) {
    return Status(strings::Substitute(
        "Invalid magic number: $0, v1 dv magic number: $1, v2 magic number: $2",
        magic, PAIMON_DV_BITMAP32_MAGIC, PAIMON_DV_BITMAP64_MAGIC));
  }

  // Java checks the size field against DeletionFile.length() before the CRC.
  // Bitmap32: size == length. Bitmap64: size == length - 8.
  int64_t expected_size = deletion_file_length;
  if (is_bitmap64) {
    if (deletion_file_length < 8) {
      return Status("Paimon deletion vector is truncated");
    }
    expected_size = deletion_file_length - 8;
  }
  if (static_cast<int64_t>(size) != expected_size) {
    return Status(strings::Substitute(
        "Size not match, actual size: $0, expected size: $1", size, expected_size));
  }
  if (buf_len < static_cast<int64_t>(size) + 8) {
    return Status("Paimon deletion vector is truncated");
  }

  const uint8_t* body = data + 4;
  uint32_t actual_crc = JavaCrc32(body, static_cast<size_t>(size));
  uint32_t stored_crc = static_cast<uint32_t>(ReadBe32(body + size));
  if (stored_crc != actual_crc) {
    return Status(strings::Substitute(
        "Invalid deletion vector checksum. Expected $0 but computed $1.",
        static_cast<uint64_t>(stored_crc), static_cast<uint64_t>(actual_crc)));
  }

  const char* payload = reinterpret_cast<const char*>(data + 8);
  size_t payload_len = static_cast<size_t>(size - 4);
  PaimonDeletionBitmap decoded;
  if (is_bitmap32) {
    paimon::RoaringBitmap32 bitmap;
    paimon::Status status = bitmap.Deserialize(payload, payload_len);
    if (!status.ok()) return BitmapStatus(status);
    int64_t bytes = static_cast<int64_t>(bitmap.GetSizeInBytes());
    decoded.bitmap32_ = std::move(bitmap);
    decoded.loaded_ = true;
    decoded.Account(tracker, bytes);
  } else {
    paimon::RoaringBitmap64 bitmap;
    paimon::Status status = bitmap.Deserialize(payload, payload_len);
    if (!status.ok()) return BitmapStatus(status);
    int64_t bytes = static_cast<int64_t>(bitmap.GetSizeInBytes());
    decoded.bitmap64_ = std::move(bitmap);
    decoded.loaded_ = true;
    decoded.Account(tracker, bytes);
  }
  *out = std::move(decoded);
  return Status::OK();
}

Status LoadPaimonDeletionVector(const uint8_t* data, int64_t len,
    PaimonDeletionBitmap* out, MemTracker* tracker) {
  if (data == nullptr || out == nullptr) {
    return Status("Paimon deletion vector is missing");
  }
  // Need the size prefix and the magic before the format is known.
  if (len < 12) return Status("Paimon deletion vector is truncated");
  int32_t magic = ReadBe32(data + 4);
  int64_t deletion_file_length;
  if (magic == PAIMON_DV_BITMAP32_MAGIC) {
    // DeletionFile.length() is the size field. The framed span is length + 8.
    deletion_file_length = len - 8;
  } else if (ToLittleEndianInt(magic) == PAIMON_DV_BITMAP64_MAGIC) {
    // DeletionFile.length() is the full framed span.
    deletion_file_length = len;
  } else {
    return Status(strings::Substitute(
        "Invalid magic number: $0, v1 dv magic number: $1, v2 magic number: $2",
        magic, PAIMON_DV_BITMAP32_MAGIC, PAIMON_DV_BITMAP64_MAGIC));
  }
  return LoadPaimonDeletionVector(
      data, len, deletion_file_length, out, tracker);
}

} // namespace impala

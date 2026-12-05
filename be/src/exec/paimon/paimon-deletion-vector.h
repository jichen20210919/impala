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

#pragma once

#include <cstdint>
#include <limits>
#include <optional>

#include <paimon/utils/roaring_bitmap32.h>
#include <paimon/utils/roaring_bitmap64.h>

#include "common/status.h"

namespace impala {

/// Java BitmapDeletionVector magic. Stored big-endian after the size prefix.
constexpr int32_t PAIMON_DV_BITMAP32_MAGIC = 1581511376;
/// Java Bitmap64DeletionVector magic. Stored little-endian after the size prefix.
constexpr int32_t PAIMON_DV_BITMAP64_MAGIC = 1681511377;

class PaimonDeletionBitmap;

/// Decodes one framed Paimon deletion vector.
///
/// `data` points at DeletionFile.offset and `len` is the exact on-disk span
/// Java reads: int32 size, int32 magic, bitmap payload, int32 CRC32 of
/// magic+payload (java.util.zip.CRC32). Bitmap32's DeletionFile.length() is
/// the size field, so that span is length + 8. Bitmap64's DeletionFile.length()
/// is the span itself, and the size field is length - 8.
///
/// The bitmap is paimon::RoaringBitmap32 or paimon::RoaringBitmap64. This path
/// does not use Iceberg Puffin or impala::RoaringBitmap64.
Status LoadPaimonDeletionVector(const uint8_t* data, int64_t len,
    PaimonDeletionBitmap* out) WARN_UNUSED_RESULT;

/// Same decode, with an explicit buffer bound and DeletionFile.length().
/// `buf_len` may be larger than the frame. Bitmap32 requires
/// size == deletion_file_length and buf_len >= deletion_file_length + 8.
/// Bitmap64 requires size == deletion_file_length - 8 and
/// buf_len >= deletion_file_length.
Status LoadPaimonDeletionVector(const uint8_t* data, int64_t buf_len,
    int64_t deletion_file_length, PaimonDeletionBitmap* out) WARN_UNUSED_RESULT;

/// Holds either a 32-bit or 64-bit Paimon deletion bitmap.
/// Contains() promotes a 32-bit bitmap to 64-bit positions. EqualOrLarger()
/// returns the next deleted position at or after `pos`, matching the paimon
/// iterator EqualOrLarger helpers used to filter deleted rows.
class PaimonDeletionBitmap {
 public:
  /// Returned by EqualOrLarger() when no deleted position remains.
  static constexpr int64_t NO_POSITION = std::numeric_limits<int64_t>::max();

  bool Contains(int64_t pos) const;
  int64_t EqualOrLarger(int64_t pos) const;
  int64_t Cardinality() const;
  bool IsEmpty() const;
  bool IsBitmap64() const;

 private:
  friend Status LoadPaimonDeletionVector(
      const uint8_t* data, int64_t len, PaimonDeletionBitmap* out);
  friend Status LoadPaimonDeletionVector(const uint8_t* data, int64_t buf_len,
      int64_t deletion_file_length, PaimonDeletionBitmap* out);

  std::optional<paimon::RoaringBitmap32> bitmap32_;
  std::optional<paimon::RoaringBitmap64> bitmap64_;
};

} // namespace impala

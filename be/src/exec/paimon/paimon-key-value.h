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
#include <cstring>
#include <string>
#include <vector>

namespace impala {

class Tuple;

/// KeyValue used by MOR merge. Production scanners attach a Tuple either as a
/// borrow (pointer into a run-reader MemPool) or as owned {@code tuple_data}.
/// Unit tests may use only key/value strings.
struct PaimonKeyValue {
  /// Primary-key columns encoded as comparable UTF-8 literals for unit tests.
  /// Production will use typed Impala slots; tests keep a single string key.
  std::string key;

  /// Paimon sequence number (higher is newer for dedup folding older→newer).
  int64_t sequence = 0;

  /// Paimon value kind: 0=INSERT, 1=UPDATE_BEFORE, 2=UPDATE_AFTER, 3=DELETE.
  int8_t value_kind = 0;

  /// Optional payload for dedup unit tests (final surviving value).
  std::string value;

  /// Physical file position before DV filtering (FILE__POSITION).
  int64_t file_position = -1;

  /// True when a DV removed this record before merge.
  bool physically_deleted = false;

  /// Borrowed Tuple bytes owned by a run-reader MemPool. Prefer over
  /// {@code tuple_data} when set. Valid until that pool is FreeAll()/Close().
  const uint8_t* tuple_ptr = nullptr;
  int tuple_len = 0;

  /// Owned deep-copied tuple bytes (mutable merge accumulators / test helpers).
  std::string tuple_data;

  bool HasTuple() const {
    return tuple_ptr != nullptr || !tuple_data.empty();
  }

  const Tuple* GetTuple() const {
    if (!tuple_data.empty()) {
      return reinterpret_cast<const Tuple*>(tuple_data.data());
    }
    if (tuple_ptr != nullptr) {
      return reinterpret_cast<const Tuple*>(tuple_ptr);
    }
    return nullptr;
  }

  int TupleByteSize() const {
    if (!tuple_data.empty()) return static_cast<int>(tuple_data.size());
    return tuple_len;
  }

  /// Point at a MemPool-owned Tuple without copying fixed bytes into a string.
  void SetBorrowedTuple(const Tuple* tuple, int byte_size) {
    tuple_ptr = reinterpret_cast<const uint8_t*>(tuple);
    tuple_len = byte_size;
    tuple_data.clear();
  }

  /// Own a copy of 'src' (or zero-fill when src is null).
  void SetOwnedTuple(const Tuple* src, int byte_size) {
    tuple_data.assign(byte_size, '\0');
    if (src != nullptr) {
      memcpy(&tuple_data[0], src, byte_size);
    }
    tuple_ptr = nullptr;
    tuple_len = 0;
  }

  /// Ensure mutable owned storage; copies from borrow if needed.
  void EnsureOwnedTuple(int byte_size) {
    if (static_cast<int>(tuple_data.size()) == byte_size) {
      tuple_ptr = nullptr;
      tuple_len = 0;
      return;
    }
    if (tuple_ptr != nullptr && tuple_len == byte_size) {
      tuple_data.assign(reinterpret_cast<const char*>(tuple_ptr), byte_size);
    } else {
      tuple_data.assign(byte_size, '\0');
    }
    tuple_ptr = nullptr;
    tuple_len = 0;
  }
};

inline constexpr int8_t PAIMON_KIND_INSERT = 0;
inline constexpr int8_t PAIMON_KIND_UPDATE_BEFORE = 1;
inline constexpr int8_t PAIMON_KIND_UPDATE_AFTER = 2;
inline constexpr int8_t PAIMON_KIND_DELETE = 3;

} // namespace impala

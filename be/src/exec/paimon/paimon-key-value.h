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

#include "runtime/types.h"

namespace impala {

class Tuple;

/// One primary-key column in Paimon ascending order. Nulls sort first.
/// Strings keep their raw bytes; callers must not stringify keys.
struct PaimonKeyField {
  ColumnType type;
  bool is_null = true;
  /// Fixed-width slot image, or the character bytes of a string.
  std::string bytes;

  static PaimonKeyField Null(const ColumnType& type) {
    PaimonKeyField field;
    field.type = type;
    field.is_null = true;
    return field;
  }

  static PaimonKeyField FromBytes(
      const ColumnType& type, const void* value, int len) {
    PaimonKeyField field;
    field.type = type;
    field.is_null = false;
    field.bytes.assign(reinterpret_cast<const char*>(value), len);
    return field;
  }
};

/// One physical KeyValue. {@code key_fields} is the primary key only.
struct PaimonKeyValue {
  std::vector<PaimonKeyField> key_fields;

  /// Higher sequence is newer. Dedup feeds older values first.
  int64_t sequence = 0;

  /// 0=INSERT, 1=UPDATE_BEFORE, 2=UPDATE_AFTER, 3=DELETE.
  int8_t value_kind = 0;

  /// Optional payload for semantic tests.
  std::string value;

  /// Physical file position. Run readers drop deleted positions before merge.
  int64_t file_position = -1;

  /// Borrowed tuple owned by a run reader. Valid until that pool is freed.
  const uint8_t* tuple_ptr = nullptr;
  int tuple_len = 0;

  /// Owned tuple bytes when the reader copied the row.
  std::string tuple_data;

  bool HasTuple() const { return tuple_ptr != nullptr || !tuple_data.empty(); }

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

  void SetBorrowedTuple(const Tuple* tuple, int byte_size) {
    tuple_ptr = reinterpret_cast<const uint8_t*>(tuple);
    tuple_len = byte_size;
    tuple_data.clear();
  }

  void SetOwnedTuple(const Tuple* src, int byte_size) {
    tuple_data.assign(byte_size, '\0');
    if (src != nullptr) {
      memcpy(&tuple_data[0], src, byte_size);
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

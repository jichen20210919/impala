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
#include <string>
#include <vector>

namespace impala {

/// Minimal in-memory KeyValue used by MOR unit tests and the Phase M1 merge core.
/// Production scanners will map Parquet/ORC physical fields into this shape (or a
/// batch-referenced equivalent) before the k-way heap.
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

  /// Deep-copied tuple bytes for materializing a surviving merge result.
  /// Empty for unit-test KeyValues that only carry key/value strings.
  std::string tuple_data;
};

inline constexpr int8_t PAIMON_KIND_INSERT = 0;
inline constexpr int8_t PAIMON_KIND_UPDATE_BEFORE = 1;
inline constexpr int8_t PAIMON_KIND_UPDATE_AFTER = 2;
inline constexpr int8_t PAIMON_KIND_DELETE = 3;

} // namespace impala

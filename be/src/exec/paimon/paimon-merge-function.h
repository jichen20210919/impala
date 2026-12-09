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

#include <optional>

#include "common/status.h"
#include "exec/paimon/paimon-key-value.h"

namespace impala {

/// Per-key reducer used by PaimonMorMerger. Run readers already drop
/// deletion-vector rows, so Add() sees only surviving versions.
class PaimonMergeFunction {
 public:
  virtual ~PaimonMergeFunction() = default;
  virtual void Reset() = 0;
  virtual void Add(const PaimonKeyValue& kv) = 0;
  /// Nullopt when the key should not emit a row (for example a final DELETE).
  virtual std::optional<PaimonKeyValue> Result() const = 0;
  /// Engines that reject a record (first-row retracts) report it here.
  /// Dedup and aggregation stay OK.
  virtual Status GetError() const { return Status::OK(); }
};

} // namespace impala

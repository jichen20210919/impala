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

#include "exec/paimon/paimon-key-value.h"

namespace impala {

/// Orders KeyValues for k-way merge: key asc, then sequence asc, then value_kind.
/// Matches the M0 notes; production typed keys replace the string key field.
class PaimonKeyComparator {
 public:
  /// Negative if a < b, 0 if equal, positive if a > b (full KeyValue order).
  int Compare(const PaimonKeyValue& a, const PaimonKeyValue& b) const;

  /// Key-only compare for per-key grouping.
  int CompareKeys(const PaimonKeyValue& a, const PaimonKeyValue& b) const;
};

} // namespace impala

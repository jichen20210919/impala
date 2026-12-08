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

/// Paimon primary-key order for k-way merge.
/// Each key field is ascending with nulls first, using the Impala slot
/// type. Full order is key, then sequence ascending, then value kind.
/// String keys compare as raw bytes, not printed literals.
class PaimonKeyComparator {
 public:
  /// Negative if a < b, 0 if equal, positive if a > b.
  int Compare(const PaimonKeyValue& a, const PaimonKeyValue& b) const;

  /// Primary key only. Equal keys with different sequences compare as 0.
  int CompareKeys(const PaimonKeyValue& a, const PaimonKeyValue& b) const;

  /// One field. Null is less than any value.
  static int CompareField(const PaimonKeyField& a, const PaimonKeyField& b);
};

} // namespace impala

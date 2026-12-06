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

#include "exec/paimon/paimon-key-comparator.h"

namespace impala {

int PaimonKeyComparator::CompareKeys(
    const PaimonKeyValue& a, const PaimonKeyValue& b) const {
  if (a.key < b.key) return -1;
  if (a.key > b.key) return 1;
  return 0;
}

int PaimonKeyComparator::Compare(
    const PaimonKeyValue& a, const PaimonKeyValue& b) const {
  int key_cmp = CompareKeys(a, b);
  if (key_cmp != 0) return key_cmp;
  if (a.sequence < b.sequence) return -1;
  if (a.sequence > b.sequence) return 1;
  if (a.value_kind < b.value_kind) return -1;
  if (a.value_kind > b.value_kind) return 1;
  return 0;
}

} // namespace impala

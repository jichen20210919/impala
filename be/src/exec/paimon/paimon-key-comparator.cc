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

#include <algorithm>

#include "runtime/raw-value.inline.h"
#include "runtime/string-value.h"

#include "common/names.h"

namespace impala {

int PaimonKeyComparator::CompareField(
    const PaimonKeyField& a, const PaimonKeyField& b) {
  if (a.is_null || b.is_null) {
    if (a.is_null && b.is_null) return 0;
    // Paimon ascending primary keys sort nulls first.
    return a.is_null ? -1 : 1;
  }
  DCHECK_EQ(a.type.type, b.type.type);
  if (a.type.IsVarLenStringType()) {
    StringValue sa(
        const_cast<char*>(a.bytes.data()), static_cast<int>(a.bytes.size()));
    StringValue sb(
        const_cast<char*>(b.bytes.data()), static_cast<int>(b.bytes.size()));
    return RawValue::Compare(&sa, &sb, a.type);
  }
  return RawValue::Compare(a.bytes.data(), b.bytes.data(), a.type);
}

int PaimonKeyComparator::CompareKeys(
    const PaimonKeyValue& a, const PaimonKeyValue& b) const {
  size_t n = std::min(a.key_fields.size(), b.key_fields.size());
  for (size_t i = 0; i < n; ++i) {
    int cmp = CompareField(a.key_fields[i], b.key_fields[i]);
    if (cmp != 0) return cmp;
  }
  if (a.key_fields.size() < b.key_fields.size()) return -1;
  if (a.key_fields.size() > b.key_fields.size()) return 1;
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

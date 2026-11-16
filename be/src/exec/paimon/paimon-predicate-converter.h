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

#include <memory>
#include <string>
#include <vector>

#include "common/status.h"

namespace paimon {
class Predicate;
}

namespace impala {

class TPaimonPredicate;

/// Converts the frontend TPaimonPredicate tree into a paimon-cpp Predicate.
///
/// paimon-cpp validates leaf field indexes against the read schema, so each leaf is
/// re-indexed to its position in 'read_field_names' (the projected columns, in read
/// order, matched case-insensitively). Leaves on columns that are not projected, or
/// with unsupported literals, are dropped. A dropped child is removed from an AND but
/// drops the whole enclosing OR. A NOT is dropped when its child was dropped or only
/// partially converted, e.g. an AND that lost a child. The result is therefore never
/// stronger than the original predicate, so the scan node's recheck of the conjuncts
/// on the returned rows gives the right result.
class PaimonPredicateConverter {
 public:
  /// Sets '*result' to the converted predicate, or to nullptr if nothing could be
  /// converted. Returns an error only for a malformed tree.
  static Status Convert(const TPaimonPredicate& t_predicate,
      const std::vector<std::string>& read_field_names,
      std::shared_ptr<paimon::Predicate>* result);
};

} // namespace impala

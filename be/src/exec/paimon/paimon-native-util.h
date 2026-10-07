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

#include <paimon/result.h>
#include <paimon/status.h>

#include <string>

#include "common/status.h"
#include "gen-cpp/PaimonObjects_types.h"
#include "rpc/thrift-util.h"

namespace impala {

/// Size in bytes of the length prefix written by the frontend PaimonSplit.serialize().
static constexpr int PAIMON_SPLIT_LENGTH_PREFIX_BYTES = 4;

/// Ids and names of the Paimon row tracking system fields read by the row_id and
/// sequence_number virtual columns, see org.apache.paimon.table.SpecialFields.
constexpr int32_t PAIMON_ROW_ID_FIELD_ID = INT32_MAX - 5;
constexpr int32_t PAIMON_SEQUENCE_NUMBER_FIELD_ID = INT32_MAX - 1;
constexpr const char* PAIMON_ROW_ID_FIELD_NAME = "_ROW_ID";
constexpr const char* PAIMON_SEQUENCE_NUMBER_FIELD_NAME = "_SEQUENCE_NUMBER";

/// Converts a non-OK paimon-cpp status into an Impala Status.
inline Status FromPaimonStatus(const paimon::Status& st) {
  DCHECK(!st.ok());
  if (st.IsCancelled()) return Status::CANCELLED;
  if (st.IsOutOfMemory()) {
    return Status::MemLimitExceeded("Paimon reader: " + st.ToString());
  }
  return Status("Paimon reader error: " + st.ToString());
}

/// Converts a non-OK Impala status into a paimon-cpp status.
inline paimon::Status ToPaimonStatus(const Status& status) {
  DCHECK(!status.ok());
  if (status.IsCancelled()) return paimon::Status::Cancelled(status.GetDetail());
  return paimon::Status::IOError(status.GetDetail());
}

/// Returned by every write operation of the Impala Paimon file system.
inline paimon::Status ReadOnlyFileSystemError() {
  return paimon::Status::NotImplemented("Impala Paimon file system is read-only");
}

/// Parses a split serialized by the frontend PaimonSplit.serialize(): a 4-byte length
/// prefix followed by a thrift TPaimonSplit.
inline Status ParsePaimonSplit(const std::string& split_bytes, TPaimonSplit* split) {
  if (split_bytes.size() <= PAIMON_SPLIT_LENGTH_PREFIX_BYTES) {
    return Status("Invalid serialized Paimon split");
  }
  uint32_t len = split_bytes.size() - PAIMON_SPLIT_LENGTH_PREFIX_BYTES;
  const uint8_t* ptr = reinterpret_cast<const uint8_t*>(split_bytes.data())
      + PAIMON_SPLIT_LENGTH_PREFIX_BYTES;
  return DeserializeThriftMsg(ptr, &len, false, split);
}

} // namespace impala

#define IMPALA_PAIMON_CONCAT_IMPL(x, y) x##y
#define IMPALA_PAIMON_CONCAT(x, y) IMPALA_PAIMON_CONCAT_IMPL(x, y)

/// Evaluates 'rexpr', which returns a paimon::Status, and returns the converted
/// Impala Status from the enclosing function if it is not OK.
#define RETURN_IF_PAIMON_ERROR(rexpr) \
  do { \
    ::paimon::Status _paimon_st = (rexpr); \
    if (UNLIKELY(!_paimon_st.ok())) { \
      return ::impala::FromPaimonStatus(_paimon_st); \
    } \
  } while (false)

#define IMPALA_PAIMON_ASSIGN_OR_RETURN_IMPL(result_name, lhs, rexpr) \
  auto&& result_name = (rexpr); \
  if (UNLIKELY(!(result_name).ok())) { \
    return ::impala::FromPaimonStatus((result_name).status()); \
  } \
  lhs = std::move(result_name).value();

/// Evaluates 'rexpr', which returns a paimon::Result<T>. On success assigns the value
/// to 'lhs', otherwise returns the converted Impala Status from the enclosing function.
#define IMPALA_PAIMON_ASSIGN_OR_RETURN(lhs, rexpr) \
  IMPALA_PAIMON_ASSIGN_OR_RETURN_IMPL( \
      IMPALA_PAIMON_CONCAT(_paimon_result_, __COUNTER__), lhs, (rexpr))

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

#include "common/global-types.h"
#include "common/status.h"

namespace arrow {
class Array;
class RecordBatch;
}

namespace impala {

class MemPool;
class SlotDescriptor;
class TupleDescriptor;

/// Materializes Arrow record batches returned by the Paimon scanners into Impala
/// tuples, one column at a time.
///
/// Both scanners are supported, so each slot type accepts the Arrow encodings produced
/// by either of them:
/// - Decimals arrive as decimal128 from paimon-cpp and as big-endian two's complement
///   binary from the JNI scanner.
/// - Strings and binaries may use 32-bit or 64-bit offsets.
/// - Timestamps with a time zone (TIMESTAMP_LTZ) are converted to 'local_tz'; those
///   without one are read as UTC.
class PaimonArrowBatchReader {
 public:
  PaimonArrowBatchReader(const TupleDescriptor* tuple_desc, const Timezone* local_tz);

  /// Checks that 'batch' has one column per slot and that each column's Arrow type
  /// can be written to its slot. Must be called for each batch before Materialize().
  /// A batch for a tuple without slots (e.g. count(*)) may have any columns.
  Status ValidateBatch(const arrow::RecordBatch& batch) const;

  /// Writes rows [start_row, start_row + num_rows) of 'batch' into 'num_rows'
  /// consecutive tuples starting at 'tuple_mem'. The tuples must be zero-initialized.
  /// Variable length data is copied into 'pool'.
  Status Materialize(const arrow::RecordBatch& batch, int64_t start_row, int num_rows,
      uint8_t* tuple_mem, MemPool* pool) const;

 private:
  /// Writes one column into the tuples. 'array' must have passed ValidateBatch().
  Status WriteColumn(const arrow::Array& array, const SlotDescriptor& slot_desc,
      int64_t start_row, int num_rows, uint8_t* tuple_mem, MemPool* pool) const;

  const TupleDescriptor* tuple_desc_;
  const Timezone* local_tz_;
};

} // namespace impala

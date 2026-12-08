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

#ifndef IMPALA_EXEC_AVRO_FILE_ROW_POSITION_H_
#define IMPALA_EXEC_AVRO_FILE_ROW_POSITION_H_

#include <cstdint>

#include "codegen/impala-ir.h"

namespace impala {

/// Zero-based file-global Avro record ordinal for Paimon deletion vectors.
/// Paimon's Avro reader starts at 0 and advances by each block's record count.
/// Block-local record_pos_ is not this ordinal. Rejected records still consume
/// a position: callers must AssignNext() before runtime filters and conjuncts.
/// The same full-file rule is enforced in Java by PaimonAvroDvRangePolicy.
class AvroFileRowPosition {
 public:
  /// True when the scan range is the whole file. A byte offset is not a row
  /// position, so partial and multi-range Avro+DV stays ineligible.
  static bool IsFullFileRange(int64_t offset, int64_t length, int64_t file_length) {
    return file_length >= 0 && offset == 0 && length == file_length;
  }

  void ResetFullFile() { next_ = 0; }

  int64_t next() const { return next_; }

  /// Position of this physical record. Advances even when the row is rejected.
  int64_t IR_ALWAYS_INLINE AssignNext() { return next_++; }

  /// True when every physical record in the block was assigned and the next
  /// block would start at block_start + block_count.
  bool FinishBlock(int64_t block_start, int64_t records_seen,
      int64_t block_count) const {
    if (records_seen != block_count) return false;
    return next_ == block_start + block_count;
  }

 private:
  int64_t next_ = 0;
};

} // namespace impala

#endif

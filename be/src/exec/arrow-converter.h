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
#include <vector>

#include "common/global-types.h"
#include "common/status.h"
#include "runtime/types.h"

#include <arrow/record_batch.h>

namespace impala {

class MemPool;
class RowBatch;
class RuntimeState;
class SlotDescriptor;
class SlotWriter;
class TupleDescriptor;

/// Static functions for converting data between Arrow and Impala.
class ArrowConverter {
public:
  /// Convert arrow::Array into an array of raw values.
  /// Null values will be converted to nullptr, other values will point into value_buffer.
  /// Caller has to ensure raw_values and value_buffer contain enough memory allocated.
  /// Var len string data will be copied into memory allocated in mem_pool.
  static Status ConvertArrowArrayToRawValues(const arrow::Array* array,
      void** raw_values, uint8_t* value_buffer, const ColumnType& type, MemPool* mem_pool,
      RuntimeState* state);

  /// Convert Impala::RowBatch into arrow::RecordBatch.
  /// Memory for buffers will be allocated from mem_pool. The arrow buffers do not own
  /// this memory, so mem_pool must not be cleared or freed while they are in use.
  static Status ConvertRowBatchToArrowRecordBatch(const RowBatch* row_batch,
      std::shared_ptr<arrow::RecordBatch>& record_batch, MemPool* mem_pool);

  /// Convert an array of raw values into an arrow::Array.
  /// Memory for buffers will be allocated from mem_pool. The arrow buffers do not own
  /// this memory, so mem_pool must not be cleared or freed while they are in use.
  static Status ConvertRawValuesToArrowArray(const void** raw_values, int num_rows,
      std::shared_ptr<arrow::Array>& arrow_array, const ColumnType& type,
      MemPool* mem_pool);
};

/// Converts arrow::RecordBatches into batches of Impala tuples of 'tuple_desc'.
///
/// The batch has one column per top-level table column read by the slots, in the order
/// of the first slot reading it. A slot may read a field nested in structs of its
/// column, e.g. 's.f'. Slots without a column path (unit tests) use a one-to-one
/// column-to-slot mapping. Most virtual slots are skipped (callers materialize them);
/// Paimon row_id / sequence_number read trailing BIGINT columns after the table
/// columns.
///
/// STRUCT slots are written inline in their tuple. ARRAY and MAP slots point to item
/// tuples allocated from the pool passed to Convert().
///
/// By default, long STRING/VARCHAR/BINARY values are copied into 'mem_pool'. When
/// zero-copy strings are enabled (see set_zero_copy_strings()), long values may point
/// into the Arrow batch until MaterializeExternalStringSlots() copies survivors into
/// 'mem_pool'.
class ArrowToTupleConverter {
public:
  explicit ArrowToTupleConverter(const TupleDescriptor* tuple_desc);
  /// Maps Arrow columns {@code 0..arrow_slot_indices.size()-1} onto the listed tuple
  /// slot ordinals. Other slots are not read from the batch (callers materialize them).
  ArrowToTupleConverter(const TupleDescriptor* tuple_desc,
      const std::vector<int>& arrow_slot_indices);
  ~ArrowToTupleConverter();

  /// When true, long top-level string slots Assign into Arrow buffers instead of
  /// copying into the MemPool. Must be set before Init(). Callers must run
  /// MaterializeExternalStringSlots() for surviving tuples before releasing the batch.
  void set_zero_copy_strings(bool v) { zero_copy_strings_ = v; }
  bool zero_copy_strings() const { return zero_copy_strings_; }

  /// Creates the slot writers. Returns an error if a scalar slot type is not supported.
  Status Init(RuntimeState* state);

  /// Converts rows [start_row_idx, end_row_idx) of 'record_batch'. The tuple of
  /// 'start_row_idx' is written to the beginning of tuple_mem.
  /// Caller has to ensure that there is enough memory allocated for the tuples.
  /// Var len string data and collection items are copied into memory allocated in
  /// mem_pool unless zero-copy strings are enabled. Clears tuple memory before writing
  /// (null indicators start unset).
  Status Convert(const arrow::RecordBatch& record_batch, int start_row_idx,
      int end_row_idx, uint8_t* tuple_mem, MemPool* mem_pool);

  /// Same as above, but converts all rows of 'record_batch'.
  Status Convert(const arrow::RecordBatch& record_batch, uint8_t* tuple_mem,
      MemPool* mem_pool);

  /// Converts only the slots whose indices appear in 'slot_indices' for rows
  /// [start_row_idx, end_row_idx). Indices refer to 'tuple_desc_->slots()'.
  /// When 'clear_tuples' is true, clears tuple memory first (same as Convert()).
  /// When false, only the listed slots are written — used for late materialization
  /// of non-filter columns into already-initialized scratch tuples.
  Status ConvertSlots(const arrow::RecordBatch& record_batch, int start_row_idx,
      int end_row_idx, uint8_t* tuple_mem, MemPool* mem_pool,
      const std::vector<int>& slot_indices, bool clear_tuples);

  /// Deep-copies non-smallified top-level string slots of selected tuples in
  /// [start_tuple_idx, end_tuple_idx) into 'mem_pool'. 'selected' may be null to
  /// materialize every tuple in the range. No-op when zero-copy strings are disabled.
  Status MaterializeExternalStringSlots(uint8_t* tuple_mem, int tuple_size,
      int start_tuple_idx, int end_tuple_idx, const bool* selected, MemPool* mem_pool);

  /// Number of top-level Arrow columns expected by Convert(), i.e. distinct top-level
  /// columns read by the slots.
  int num_columns() const { return num_columns_; }

private:
  /// Writes rows [start_row, start_row + num_rows) of 'array' into the slot of
  /// 'num_rows' tuples starting at 'tuple_mem', 'tuple_size' bytes apart.
  Status WriteSlot(const arrow::Array& array, const SlotDescriptor& slot_desc,
      int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size,
      MemPool* pool);

  Status WriteScalarSlot(const arrow::Array& array, const SlotDescriptor& slot_desc,
      int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size,
      MemPool* pool);

  Status WriteStructSlot(const arrow::Array& array, const SlotDescriptor& slot_desc,
      int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size,
      MemPool* pool);

  template <typename ListArrayT>
  Status WriteCollectionSlot(const arrow::Array& array, const SlotDescriptor& slot_desc,
      int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size,
      MemPool* pool);

  const TupleDescriptor* tuple_desc_;
  RuntimeState* state_ = nullptr;
  /// One writer per scalar top-level slot of 'tuple_desc_', in slot order. Complex
  /// slots store nullptr and are handled by WriteSlot().
  std::vector<std::unique_ptr<SlotWriter>> slot_writers_;
  /// Index of the batch column read by each slot of 'tuple_desc_'.
  std::vector<int> slot_columns_;
  /// Number of batch columns, i.e. distinct top-level columns read by the slots.
  int num_columns_ = 0;
  /// See set_zero_copy_strings().
  bool zero_copy_strings_ = false;
};

} // namespace impala

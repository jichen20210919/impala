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

#include "common/status.h"
#include "gen-cpp/Query_types.h"
#include "runtime/descriptors.h"

#include <memory>
#include <string>
#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>

namespace impala {

class RuntimeState;
class PaimonScanNode;

/// Base class for Paimon scanners. A scanner produces Arrow C data interface batches
/// for the splits assigned to its PaimonScanNode.
class PaimonScannerBase {
 public:
  explicit PaimonScannerBase(PaimonScanNode& scan_node);
  virtual ~PaimonScannerBase() = default;

  /// Collects the projected field ids and prepares scanner specific state.
  virtual Status Prepare(RuntimeState* state);

  /// Initializes this object after Prepare().
  virtual Status Init(RuntimeState* state);

  /// Starts the scan.
  virtual Status ScanTable(RuntimeState* state);

  /// Gets the next arrow batch. Sets 'rows' to 0 when there are no more batches.
  virtual Status GetNextBatchDirect(RuntimeState* state, struct ArrowArray** array,
      struct ArrowSchema** schema, long* rows, void* arg);

  /// Returns the row count for count(*) optimization. Only implemented by the native
  /// scanner when the FE set count_star_slot_offset.
  virtual Status CountRows(RuntimeState* state, int64_t* row_count);

  /// Returns the scanner specific argument passed to GetNextBatchDirect().
  virtual void* GetNextBatchArg(RuntimeState* state);

  /// Called after a batch is fetched. JNI scanner tracks JVM off-heap usage;
  /// native scanner is a no-op.
  virtual Status OnArrowBatchFetched(long offheap_consumed_bytes);

  /// Adapts a batch imported from the scanner to the layout of the scan tuple, for
  /// example by dropping columns that were not requested. The default does nothing.
  virtual Status NormalizeBatch(std::shared_ptr<arrow::RecordBatch>* batch);

  /// Releases all resources held by the scanner. Must be safe to call even if
  /// Prepare() failed or was never called.
  virtual void Close(RuntimeState* state);

  /// Returns true if the batches end with a column that is not read by any slot. It is
  /// removed by NormalizeBatch().
  bool has_extra_column() const { return has_extra_column_; }

  /// Returns true if the batches start with a '_VALUE_KIND' column that is read by
  /// ROW__KIND slots. The scan node removes it from the batches.
  bool read_row_kind() const { return read_row_kind_; }

  /// True when INPUT__FILE__NAME / FILE__POSITION / PARTITION__VALUE__SERIALIZED /
  /// BUCKET_ID slots need values from TPaimonSplit metadata.
  bool read_split_metadata() const { return read_split_metadata_; }

 protected:
  /// Fills 'project_field_ids_' and 'project_field_names_' with the top-level columns
  /// read by the slots of 'tuple_desc_', each once, in the order of their first slot.
  /// Nested slots, e.g. 's.f', read their whole top-level column. This is the column
  /// order of the batches read by the scanners, see ArrowToTupleConverter.
  /// The row tracking fields read by row_id / sequence_number slots follow the table
  /// columns, _ROW_ID first.
  /// Also sets 'read_row_kind_' if the tuple has a ROW__KIND slot.
  Status CollectProjection();

  PaimonScanNode& scan_node_;
  /// Top level TupleDescriptor.
  const TupleDescriptor* tuple_desc_;
  const std::string table_name_;
  std::vector<int32_t> project_field_ids_;
  std::vector<std::string> project_field_names_;
  /// Number of table columns at the start of 'project_field_ids_', i.e. without the row
  /// tracking fields.
  int num_table_columns_ = 0;
  /// True if the batches must keep the '_VALUE_KIND' row kind column.
  bool read_row_kind_ = false;
  /// See read_split_metadata().
  bool read_split_metadata_ = false;
  /// See has_extra_column().
  bool has_extra_column_ = false;
};

} // namespace impala

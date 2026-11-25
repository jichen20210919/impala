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

#include "common/global-types.h"
#include "exec/scan-node.h"
#include "gen-cpp/PaimonObjects_types.h"
#include "runtime/descriptors.h"

#include <arrow/record_batch.h>
#include <memory>

namespace impala {

class ExecNode;
class PaimonArrowBatchReader;
class RuntimeState;
class Status;
class PaimonScanPlanNode;
class PaimonScannerBase;
class PaimonJniScanner;
class PaimonNativeScanner;
class PaimonScannerFactory;

/// Scan node for a Paimon table.
/// The actual reading is delegated to a PaimonScannerBase implementation chosen by the
/// frontend through TPaimonScanNode.paimon_scan_type:
/// - PaimonJniScanner calls into the Paimon Java API through JNI. It works for both
///   data tables and metadata tables. The Java side writes batches of InternalRows to
///   Arrow record batches in off-heap memory and passes the pointers back.
/// - PaimonNativeScanner reads data splits with paimon-cpp in the backend.
/// Both scanners return Arrow C data interface structs, which this node imports and
/// converts into Impala RowBatches with PaimonArrowBatchReader (column-at-a-time
/// materialization). Bloom runtime filters are evaluated on the materialized rows.
///
/// The flow of scanning is:
/// 1. Open(): create the scanner, prepare it with the splits from the scan ranges and
///    start the scan.
/// 2. GetNext(): fetch the next Arrow batch from the scanner when the current one is
///    consumed, materialize a slice of it into the RowBatch column by column, then
///    evaluate runtime filters and conjuncts on each row.
/// 3. Close(): release the current Arrow batch, then close the scanner.
///
/// Note:
///   This scan node can be executed on any executor.
class PaimonScanNode : public ScanNode {
 public:
  PaimonScanNode(
      ObjectPool* pool, const PaimonScanPlanNode& pnode, const DescriptorTbl& descs);
  ~PaimonScanNode() override;

  /// Initializes counters and the tuple descriptor.
  Status Prepare(RuntimeState* state) override;

  /// Creates the scanner and the row reader, and starts the scan.
  Status Open(RuntimeState* state) override;

  /// Fills the next rowbatch with the results returned by the Paimon scan.
  Status GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) override;

  /// Finalize and close this operator.
  void Close(RuntimeState* state) override;

 protected:
  /// The TupleId and TupleDescriptor of the tuple that this scan node will populate.
  const TupleId tuple_id_;
  const TupleDescriptor* tuple_desc_ = nullptr;
  const TPaimonScanNode scan_node_;
  /// The table name.
  const std::string table_name_;
  friend class PaimonScannerBase;
  friend class PaimonJniScanner;
  friend class PaimonNativeScanner;
  friend class PaimonScannerFactory;

 private:
  /// Scanner that produces Arrow batches, either through JNI or paimon-cpp.
  std::shared_ptr<PaimonScannerBase> scanner_;

  /// Materializes the Arrow batches into Impala tuples.
  std::unique_ptr<PaimonArrowBatchReader> batch_reader_;

  /// Get the next arrow row record batch from the scanner.
  /// Sets 'has_rows' to false if no record is available anymore.
  Status GetNextBatchIfNeeded(RuntimeState* state, bool* has_rows);

  /// Evaluates runtime filters and conjuncts on the 'num_rows' tuples at 'slice_mem'
  /// and commits the rows that pass to 'row_batch'. The tuples of committed rows are
  /// moved to the front of 'tuple_buffer'. Stops early when the limit is reached.
  /// Returns the number of tuples processed.
  int FilterAndCommitRows(
      uint8_t* slice_mem, int num_rows, uint8_t* tuple_buffer, RowBatch* row_batch);

  /// Returns false if any runtime filter rejects 'row'.
  bool EvalRuntimeFilters(TupleRow* row);

  /// Adds the rows counted since the last call to the runtime filter profiles.
  void UpdateFilterStats();

  /// Per runtime filter counts of rows checked and rejected, indexed like
  /// 'filter_ctxs_'.
  std::vector<int64_t> filter_rows_considered_;
  std::vector<int64_t> filter_rows_rejected_;

  /// Indicates whether the splits are empty. If so, the scanner is not created and
  /// GetNext() returns eos directly.
  bool splits_empty_;

  /// current unconsumed arrow record batch.
  std::shared_ptr<arrow::RecordBatch> paimon_arrow_record_batch_holder_;
  /// current row_count of the arrow record batch.
  long arrow_record_batch_row_count_;
  /// current row_index of the arrow record batch.
  long arrow_record_batch_row_index_;
  /// Paimon scan specific counters.
  RuntimeProfile::Counter* scan_open_timer_;
  RuntimeProfile::Counter* paimon_api_scan_timer_;
};

} // namespace impala

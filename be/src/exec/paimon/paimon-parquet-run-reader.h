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

#include <boost/scoped_ptr.hpp>
#include <memory>
#include <string>
#include <vector>

#include "exec/filter-context.h"
#include "exec/hdfs-scanner.h"
#include "exec/paimon/paimon-deletion-vector.h"
#include "exec/paimon/paimon-run-reader.h"
#include "exec/scanner-context.h"
#include "gen-cpp/PaimonObjects_generated.h"
#include "runtime/bufferpool/buffer-pool.h"
#include "runtime/io/request-ranges.h"
#include "runtime/mem-pool.h"
#include "runtime/row-batch.h"

namespace impala {

class HdfsFileDesc;
class HdfsScanNodeBase;
class RuntimeState;
class SlotDescriptor;

/// Scan-node services used to open one Parquet file as an ordered run.
/// PaimonMorScanNode implements this. The reader does not own the host.
class PaimonParquetRunHost {
 public:
  virtual ~PaimonParquetRunHost() = default;

  virtual HdfsScanNodeBase* scan_node() = 0;

  virtual Status RegisterRunFile(int64_t partition_id, const std::string& path,
      int64_t file_len, THdfsFileFormat::type format, HdfsFileDesc** desc) = 0;

  /// Rows skipped by a deletion vector inside this run, before merge.
  virtual void AddDvRowsSkipped(int64_t n) { (void)n; }

  virtual Status StartNextScanRangeForRun(
      const std::vector<FilterContext>& filter_ctxs, int64_t* reservation,
      io::ScanRange** scan_range) = 0;

  virtual BufferPool::ClientHandle* BufferPoolClientForRun() = 0;

  virtual Status OpenParquetScanner(
      ScannerContext* context, boost::scoped_ptr<HdfsScanner>* scanner) = 0;
};

/// Sequential Parquet or ORC ordered-run reader. Row groups and stripes are
/// consumed in file order. One file is one run. ORC uses {@code paimon.id}
/// inside HdfsOrcScanner. Value predicates are not installed as a
/// SearchArgument. A deletion vector is applied to physical positions
/// before the row is handed to the merger.
class PaimonParquetRunReader : public PaimonRunReader {
 public:
  PaimonParquetRunReader(PaimonParquetRunHost* host, RuntimeState* state,
      const org::apache::impala::fb::FbPaimonMergeFile* file,
      const std::vector<const SlotDescriptor*>& key_slots,
      const SlotDescriptor* sequence_slot, const SlotDescriptor* value_kind_slot,
      const SlotDescriptor* file_pos_slot);

  Status Open(RuntimeState* state) override;
  Status Next(PaimonKeyValueBatch* batch, bool* eos) override;
  void Close(RuntimeState* state) override;

  const PaimonRunMetadata& metadata() const override { return meta_; }

 private:
  Status LoadDeletionVector(RuntimeState* state);
  Status OpenScanner(RuntimeState* state);
  Status ConvertBatch(RowBatch* row_batch, PaimonKeyValueBatch* out);
  THdfsFileFormat::type FileFormat() const;

  PaimonParquetRunHost* host_;
  RuntimeState* state_;
  const org::apache::impala::fb::FbPaimonMergeFile* file_;
  PaimonRunMetadata meta_;
  std::vector<const SlotDescriptor*> key_slots_;
  const SlotDescriptor* sequence_slot_ = nullptr;
  const SlotDescriptor* value_kind_slot_ = nullptr;
  const SlotDescriptor* file_pos_slot_ = nullptr;

  std::unique_ptr<PaimonDeletionBitmap> deletion_bitmap_;
  boost::scoped_ptr<ScannerContext> scanner_ctx_;
  boost::scoped_ptr<HdfsScanner> scanner_;
  io::ScanRange* scan_range_ = nullptr;
  std::unique_ptr<RowBatch> row_batch_;
  /// Owns DeepCopy'd tuples borrowed by KeyValue until Close().
  std::unique_ptr<MemPool> varlen_pool_;
  bool opened_ = false;
  bool closed_ = false;
  int64_t next_file_pos_ = 0;
};

} // namespace impala

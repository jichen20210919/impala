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

#include "exec/hdfs-scanner.h"
#include "exec/paimon/paimon-deletion-vector.h"
#include "exec/paimon/paimon-run-reader.h"
#include "exec/scanner-context.h"
#include "gen-cpp/Descriptors_types.h"
#include "gen-cpp/PaimonObjects_generated.h"
#include "runtime/row-batch.h"

namespace impala {

class HdfsScanNodeBase;
class MemPool;
class RuntimeState;
class SlotDescriptor;
class TupleDescriptor;

/// Sequential Parquet/ORC ordered-run reader for Paimon MOR.
/// Advances row groups / stripes via HdfsParquetScanner or HdfsOrcScanner GetNext
/// (MT path; no parallel row-batch queue). Applies DV-before-merge filtering.
class PaimonColumnarRunReader : public PaimonRunReader {
 public:
  /// 'host' is the MOR scan node (HdfsScanNodeBase) used to create scanners.
  /// 'file' FlatBuffer is owned by the plan thrift buffer.
  PaimonColumnarRunReader(HdfsScanNodeBase* host, RuntimeState* state,
      const org::apache::impala::fb::FbPaimonMergeFile* file,
      const std::vector<SlotDescriptor*>& key_slots,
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

  HdfsScanNodeBase* host_;
  RuntimeState* state_;
  const org::apache::impala::fb::FbPaimonMergeFile* file_;
  PaimonRunMetadata meta_;
  std::vector<SlotDescriptor*> key_slots_;
  const SlotDescriptor* sequence_slot_ = nullptr;
  const SlotDescriptor* value_kind_slot_ = nullptr;
  const SlotDescriptor* file_pos_slot_ = nullptr;

  std::unique_ptr<PaimonDeletionBitmap> deletion_bitmap_;
  std::unique_ptr<io::RequestContext> reader_context_;
  boost::scoped_ptr<ScannerContext> scanner_ctx_;
  boost::scoped_ptr<HdfsScanner> scanner_;
  io::ScanRange* scan_range_ = nullptr;
  std::unique_ptr<RowBatch> row_batch_;
  /// Owns deep-copied varlen slot data referenced by KeyValue::tuple_data.
  std::unique_ptr<MemPool> varlen_pool_;
  bool opened_ = false;
  bool closed_ = false;
  int64_t next_file_pos_ = 0;
};

} // namespace impala

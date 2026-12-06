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
#include "exec/paimon/paimon-deletion-vector.h"
#include "exec/paimon/paimon-key-value.h"
#include "gen-cpp/PaimonObjects_generated.h"

namespace impala {

class RuntimeState;

/// Batch of KeyValues from one ordered run (one physical file).
struct PaimonKeyValueBatch {
  void Clear() { rows.clear(); }
  std::vector<PaimonKeyValue> rows;
};

/// Metadata for one file inside an FbPaimonMergeSplit.
struct PaimonRunMetadata {
  std::string path;
  int64_t offset = 0;
  int64_t length = -1;
  int64_t file_size = -1;
  std::string file_format;
  int32_t schema_id = -1;
  int32_t level = -1;
  int32_t file_index = -1;
};

/// Ordered run reader: physical decode → optional DV filter → KeyValues in
/// merge-comparator order (Parquet row-group 0..N for the Parquet impl).
class PaimonRunReader {
 public:
  virtual ~PaimonRunReader() = default;

  virtual Status Open(RuntimeState* state) = 0;
  virtual Status Next(PaimonKeyValueBatch* batch, bool* eos) = 0;
  virtual void Close(RuntimeState* state) = 0;

  virtual const PaimonRunMetadata& metadata() const = 0;
};

/// In-memory run for unit tests. Applies DV by marking/skipping rows whose
/// file_position is in 'deletion_bitmap' (when non-null).
class PaimonMemoryRunReader : public PaimonRunReader {
 public:
  PaimonMemoryRunReader(PaimonRunMetadata meta, std::vector<PaimonKeyValue> rows,
      std::unique_ptr<PaimonDeletionBitmap> deletion_bitmap = nullptr);

  Status Open(RuntimeState* state) override;
  Status Next(PaimonKeyValueBatch* batch, bool* eos) override;
  void Close(RuntimeState* state) override;

  const PaimonRunMetadata& metadata() const override { return meta_; }

 private:
  PaimonRunMetadata meta_;
  std::vector<PaimonKeyValue> rows_;
  std::unique_ptr<PaimonDeletionBitmap> deletion_bitmap_;
  size_t next_idx_ = 0;
  bool opened_ = false;
  bool closed_ = false;
};

/// Builds PaimonRunMetadata from FlatBuffer merge-file metadata.
PaimonRunMetadata RunMetadataFromFb(
    const org::apache::impala::fb::FbPaimonMergeFile* file);

} // namespace impala

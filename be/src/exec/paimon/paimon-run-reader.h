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
#include "exec/paimon/paimon-key-value.h"
#include "gen-cpp/PaimonObjects_generated.h"
#include "runtime/descriptors.h"

namespace impala {

class RuntimeState;
class Tuple;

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
  bool has_deletion_vector = false;
};

/// Level 0 files overlap, so they must stay separate runs. Higher levels are
/// also one file per run until non-overlap is proven. A negative level is the
/// only value treated as concatenable, and Paimon does not produce one.
inline bool ConcatenatesRunLevel(int32_t level) {
  return level < 0;
}

/// Ordered run reader. One physical file is one run, in file order.
/// A deletion vector is applied inside the run, before rows are merged.
/// A reader that is told a vector exists but is not given the bitmap fails.
class PaimonRunReader {
 public:
  virtual ~PaimonRunReader() = default;

  virtual Status Open(RuntimeState* state) = 0;
  virtual Status Next(PaimonKeyValueBatch* batch, bool* eos) = 0;
  virtual void Close(RuntimeState* state) = 0;

  virtual const PaimonRunMetadata& metadata() const = 0;
};

/// In-memory run for tests. Yields rows in the order they were supplied.
/// When {@code meta.has_deletion_vector} is set, pass the decoded positions.
/// Those positions are dropped before {@code Next} returns.
class PaimonMemoryRunReader : public PaimonRunReader {
 public:
  PaimonMemoryRunReader(PaimonRunMetadata meta, std::vector<PaimonKeyValue> rows);
  PaimonMemoryRunReader(PaimonRunMetadata meta, std::vector<PaimonKeyValue> rows,
      std::vector<int64_t> deleted_positions);

  Status Open(RuntimeState* state) override;
  Status Next(PaimonKeyValueBatch* batch, bool* eos) override;
  void Close(RuntimeState* state) override;

  const PaimonRunMetadata& metadata() const override { return meta_; }

 private:
  bool IsDeleted(int64_t file_position) const;

  PaimonRunMetadata meta_;
  std::vector<PaimonKeyValue> rows_;
  std::vector<int64_t> deleted_positions_;
  bool dv_loaded_ = false;
  size_t next_idx_ = 0;
  bool opened_ = false;
  bool closed_ = false;
};

/// Copy one primary-key slot into a typed field. Strings are raw character
/// bytes, not printed literals.
PaimonKeyField KeyFieldFromSlotBytes(const Tuple* tuple, const ColumnType& type,
    const NullIndicatorOffset& null_indicator, int tuple_offset);

PaimonRunMetadata RunMetadataFromFb(
    const org::apache::impala::fb::FbPaimonMergeFile* file);

/// One file becomes one run, in split order. Refuses to concatenate a level.
Status OrderedRunsFromMergeSplit(
    const org::apache::impala::fb::FbPaimonMergeSplit* split,
    std::vector<PaimonRunMetadata>* runs);

} // namespace impala

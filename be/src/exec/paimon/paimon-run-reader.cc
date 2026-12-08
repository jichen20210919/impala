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

#include "exec/paimon/paimon-run-reader.h"

#include <gutil/strings/substitute.h>

#include "runtime/string-value.h"
#include "runtime/tuple.h"

#include "common/names.h"

using org::apache::impala::fb::FbPaimonMergeFile;
using org::apache::impala::fb::FbPaimonMergeSplit;

namespace impala {

PaimonKeyField KeyFieldFromSlotBytes(const Tuple* tuple, const ColumnType& type,
    const NullIndicatorOffset& null_indicator, int tuple_offset) {
  DCHECK(tuple != nullptr);
  if (tuple->IsNull(null_indicator)) return PaimonKeyField::Null(type);
  const void* slot = tuple->GetSlot(tuple_offset);
  if (type.IsVarLenStringType()) {
    const StringValue* value = reinterpret_cast<const StringValue*>(slot);
    if (value->Len() == 0) {
      return PaimonKeyField::FromBytes(type, "", 0);
    }
    return PaimonKeyField::FromBytes(type, value->Ptr(), value->Len());
  }
  return PaimonKeyField::FromBytes(type, slot, type.GetSlotSize());
}

PaimonRunMetadata RunMetadataFromFb(const FbPaimonMergeFile* file) {
  PaimonRunMetadata meta;
  if (file == nullptr) return meta;
  if (file->path() != nullptr) meta.path = file->path()->str();
  meta.offset = file->offset();
  meta.length = file->length();
  meta.file_size = file->file_size();
  if (file->file_format() != nullptr) meta.file_format = file->file_format()->str();
  meta.schema_id = file->schema_id();
  meta.level = file->level();
  meta.file_index = file->file_index();
  meta.has_deletion_vector = file->deletion_vector() != nullptr;
  return meta;
}

Status OrderedRunsFromMergeSplit(
    const FbPaimonMergeSplit* split, vector<PaimonRunMetadata>* runs) {
  DCHECK(runs != nullptr);
  if (split == nullptr) return Status("Paimon merge split is missing");
  runs->clear();
  if (split->files() == nullptr) return Status::OK();
  runs->reserve(split->files()->size());
  for (flatbuffers::uoffset_t i = 0; i < split->files()->size(); ++i) {
    PaimonRunMetadata meta = RunMetadataFromFb(split->files()->Get(i));
    if (ConcatenatesRunLevel(meta.level)) {
      return Status(Substitute(
          "Paimon NATIVE_HDFS does not concatenate level $0 run '$1'",
          meta.level, meta.path));
    }
    runs->push_back(std::move(meta));
  }
  return Status::OK();
}

PaimonMemoryRunReader::PaimonMemoryRunReader(
    PaimonRunMetadata meta, vector<PaimonKeyValue> rows)
  : meta_(std::move(meta)), rows_(std::move(rows)) {}

PaimonMemoryRunReader::PaimonMemoryRunReader(
    PaimonRunMetadata meta, vector<PaimonKeyValue> rows,
    vector<int64_t> deleted_positions)
  : meta_(std::move(meta)),
    rows_(std::move(rows)),
    deleted_positions_(std::move(deleted_positions)),
    dv_loaded_(true) {}

bool PaimonMemoryRunReader::IsDeleted(int64_t file_position) const {
  for (int64_t deleted : deleted_positions_) {
    if (deleted == file_position) return true;
  }
  return false;
}

Status PaimonMemoryRunReader::Open(RuntimeState* state) {
  (void)state;
  DCHECK(!opened_);
  DCHECK(!closed_);
  if (meta_.has_deletion_vector && !dv_loaded_) {
    return Status(Substitute(
        "Paimon NATIVE_HDFS run '$0' has a deletion vector that was not "
        "loaded before merge",
        meta_.path));
  }
  opened_ = true;
  next_idx_ = 0;
  return Status::OK();
}

Status PaimonMemoryRunReader::Next(PaimonKeyValueBatch* batch, bool* eos) {
  DCHECK(opened_);
  DCHECK(!closed_);
  DCHECK(batch != nullptr);
  DCHECK(eos != nullptr);
  batch->Clear();
  if (next_idx_ >= rows_.size()) {
    *eos = true;
    return Status::OK();
  }
  // File order. Drop deleted positions before this run can affect the merge.
  for (size_t i = next_idx_; i < rows_.size(); ++i) {
    if (dv_loaded_ && IsDeleted(rows_[i].file_position)) continue;
    batch->rows.push_back(std::move(rows_[i]));
  }
  next_idx_ = rows_.size();
  *eos = true;
  return Status::OK();
}

void PaimonMemoryRunReader::Close(RuntimeState* state) {
  (void)state;
  closed_ = true;
  rows_.clear();
}

} // namespace impala

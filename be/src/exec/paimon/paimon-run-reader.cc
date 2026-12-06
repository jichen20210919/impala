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

#include "common/logging.h"

#include "common/names.h"

using org::apache::impala::fb::FbPaimonMergeFile;

namespace impala {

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
  return meta;
}

PaimonMemoryRunReader::PaimonMemoryRunReader(PaimonRunMetadata meta,
    std::vector<PaimonKeyValue> rows,
    std::unique_ptr<PaimonDeletionBitmap> deletion_bitmap)
  : meta_(std::move(meta)),
    rows_(std::move(rows)),
    deletion_bitmap_(std::move(deletion_bitmap)) {}

Status PaimonMemoryRunReader::Open(RuntimeState* state) {
  DCHECK(!opened_);
  opened_ = true;
  next_idx_ = 0;
  // Apply DV-before-merge: drop physically deleted positions.
  if (deletion_bitmap_ != nullptr && !deletion_bitmap_->IsEmpty()) {
    std::vector<PaimonKeyValue> kept;
    kept.reserve(rows_.size());
    for (PaimonKeyValue& kv : rows_) {
      if (kv.file_position >= 0 && deletion_bitmap_->Contains(kv.file_position)) {
        continue;
      }
      kept.push_back(std::move(kv));
    }
    rows_.swap(kept);
  }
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
  // Return remaining rows in one batch (tests use small runs).
  batch->rows.insert(batch->rows.end(),
      std::make_move_iterator(rows_.begin() + next_idx_),
      std::make_move_iterator(rows_.end()));
  next_idx_ = rows_.size();
  *eos = true;
  return Status::OK();
}

void PaimonMemoryRunReader::Close(RuntimeState* state) {
  closed_ = true;
  rows_.clear();
}

} // namespace impala

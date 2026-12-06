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

#include "exec/paimon/paimon-run-reader.h"

namespace impala {

/// Sequentially concatenates non-overlapping ordered runs into one logical run.
/// Opens children lazily (one active file) to bound FD / scanner pressure.
/// Callers must supply children already ordered by primary key range.
class PaimonConcatenatingRunReader : public PaimonRunReader {
 public:
  explicit PaimonConcatenatingRunReader(
      std::vector<std::unique_ptr<PaimonRunReader>> readers);

  Status Open(RuntimeState* state) override;
  Status Next(PaimonKeyValueBatch* batch, bool* eos) override;
  void Close(RuntimeState* state) override;

  const PaimonRunMetadata& metadata() const override { return meta_; }

 private:
  Status OpenCurrent();

  std::vector<std::unique_ptr<PaimonRunReader>> readers_;
  PaimonRunMetadata meta_;
  RuntimeState* state_ = nullptr;
  size_t current_ = 0;
  bool opened_ = false;
  bool closed_ = false;
};

/// Collapses LSM level > 0 files that share a level into concatenated sections.
/// Level 0 / unknown levels stay as separate overlapping heap inputs.
/// Returns the number of physical files absorbed into multi-file sections.
int64_t GroupNonOverlappingSortedSections(
    std::vector<std::unique_ptr<PaimonRunReader>> file_readers,
    std::vector<std::unique_ptr<PaimonRunReader>>* out);

} // namespace impala

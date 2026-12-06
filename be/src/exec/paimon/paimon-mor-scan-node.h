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

#include <string>
#include <vector>

#include "exec/paimon/paimon-dedup-merge-function.h"
#include "exec/scan-node.h"
#include "gen-cpp/PaimonObjects_generated.h"

namespace impala {

class RuntimeState;
class Status;

/// Plan-time state for Impala-native Paimon MOR (Phase M1 scaffolding).
/// Parses FbPaimonMergeSplit payloads; Parquet run readers are not wired yet.
class PaimonMorScanPlanNode : public ScanPlanNode {
 public:
  Status Init(const TPlanNode& tnode, FragmentState* state) override;
  Status CreateExecNode(RuntimeState* state, ExecNode** node) const override;
  ~PaimonMorScanPlanNode() override {}

  /// Validated FlatBuffer roots owned by 'tnode' binary buffers.
  std::vector<const org::apache::impala::fb::FbPaimonMergeSplit*> merge_splits_;
};

/// Gated MOR scan: validates merge-split metadata and links the dedup merge
/// core. Open() fails closed when any split has files until run readers land.
class PaimonMorScanNode : public ScanNode {
 public:
  PaimonMorScanNode(ObjectPool* pool, const PaimonMorScanPlanNode& pnode,
      const DescriptorTbl& descs);
  ~PaimonMorScanNode() override;

  Status Prepare(RuntimeState* state) override;
  Status Open(RuntimeState* state) override;
  Status GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) override;
  void Close(RuntimeState* state) override;

 private:
  const std::vector<const org::apache::impala::fb::FbPaimonMergeSplit*>&
      merge_splits_;
  /// Instantiated so M1 links against the dedup merge unit core.
  PaimonDedupMergeFunction merge_fn_;
  int64_t total_files_ = 0;
  RuntimeProfile::Counter* merge_splits_counter_ = nullptr;
  RuntimeProfile::Counter* merge_files_counter_ = nullptr;
};

} // namespace impala

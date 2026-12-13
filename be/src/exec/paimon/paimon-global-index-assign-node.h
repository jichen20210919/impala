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

#include "exec/exec-node.h"

namespace impala {

/// Per-fragment GlobalIndexAssigner for DISTRIBUTED cross-partition KEY_DYNAMIC inserts.
/// Phase 2 wires JNI Paimon assigner here; until then rows pass through unchanged.
class PaimonGlobalIndexAssignPlanNode : public PlanNode {
 public:
  Status Init(const TPlanNode& tnode, FragmentState* state) override;
  Status CreateExecNode(RuntimeState* state, ExecNode** node) const override;
  ~PaimonGlobalIndexAssignPlanNode() override {}
};

class PaimonGlobalIndexAssignNode : public ExecNode {
 public:
  PaimonGlobalIndexAssignNode(ObjectPool* pool,
      const PaimonGlobalIndexAssignPlanNode& pnode, const DescriptorTbl& descs);

  Status Prepare(RuntimeState* state) override;
  Status Open(RuntimeState* state) override;
  Status GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) override;
  void Close(RuntimeState* state) override;
};

} // namespace impala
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

#include <jni.h>
#include <memory>
#include <string>
#include <vector>

#include "exec/exec-node.h"
#include "runtime/descriptors.h"

namespace arrow {
class RecordBatch;
}

namespace impala {

class ArrowToTupleConverter;

class PaimonIndexBootstrapScanPlanNode : public PlanNode {
 public:
  Status Init(const TPlanNode& tnode, FragmentState* state) override;
  Status CreateExecNode(RuntimeState* state, ExecNode** node) const override;
  ~PaimonIndexBootstrapScanPlanNode() override {}

  std::string jni_tbl_obj_;
  std::vector<TSlotId> data_column_slot_ids_;
  TSlotId assigned_bucket_slot_id_ = TSlotId(-1);
  int32_t num_assigners_ = 1;
};

/// JNI {@code IndexBootstrap} scan for DISTRIBUTED cross-partition KEY_DYNAMIC inserts.
class PaimonIndexBootstrapScanNode : public ExecNode {
 public:
  PaimonIndexBootstrapScanNode(ObjectPool* pool,
      const PaimonIndexBootstrapScanPlanNode& pnode, const DescriptorTbl& descs);

  static Status InitJNI() WARN_UNUSED_RESULT;

  Status Prepare(RuntimeState* state) override;
  Status Open(RuntimeState* state) override;
  Status GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) override;
  void Close(RuntimeState* state) override;

 private:
  Status FillBatch(RuntimeState* state, RowBatch* row_batch, int* added);

  const SlotDescriptor* assigned_bucket_slot_ = nullptr;
  std::vector<int> arrow_data_slot_indices_;
  std::unique_ptr<ArrowToTupleConverter> arrow_converter_;

  bool scan_eos_ = false;
  std::shared_ptr<arrow::RecordBatch> pending_arrow_batch_;
  std::vector<int32_t> pending_buckets_;
  int pending_row_idx_ = 0;

  RuntimeProfile::Counter* scan_timer_ = nullptr;
  RuntimeProfile::Counter* rows_emitted_counter_ = nullptr;

  inline static jclass scanner_jni_cl_ = nullptr;
  inline static jmethodID scanner_jni_ctor_ = nullptr;
  inline static jmethodID scanner_jni_open_ = nullptr;
  inline static jmethodID scanner_jni_get_next_ = nullptr;
  inline static jmethodID scanner_jni_close_ = nullptr;

  jobject j_scanner_ = nullptr;
  int32_t num_assigners_ = 1;
};

} // namespace impala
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

#include "common/status.h"
#include "exec/paimon/paimon-scanner-base.h"
#include "runtime/descriptors.h"
#include "runtime/mem-tracker.h"
#include "util/runtime-profile.h"

#include <jni.h>
#include <string>
#include <arrow/c/bridge.h>

namespace impala {

class RuntimeState;
class PaimonScanNode;
class MemTracker;
/// Adapter class of the FE PaimonJniScanner, wraps the JNI calls as C++ methods.
class PaimonJniScanner: public PaimonScannerBase {
 public:
  explicit PaimonJniScanner(PaimonScanNode& scan_node);

  /// JNI setup. Creates global references for Java classes and finds method ids.
  /// Initializes static members, should be called once per process lifecycle.
  static Status InitJNI() WARN_UNUSED_RESULT;

  virtual Status Prepare(RuntimeState * state) override ;

  // Initializes this object, creates the java metadata scanner object.
  Status Init(RuntimeState * state) override ;

  /// Executes an Paimon scan through JNI.
  Status ScanTable(RuntimeState * state) override ;

  /// Gets the next arrow batch from 'org.apache.impala.util.paimon.PaimonJniScanner'.
  Status GetNextBatchDirect(RuntimeState * state, struct ArrowArray** array,
      struct ArrowSchema** schema, long* rows, void* arg) override ;
  void* GetNextBatchArg(RuntimeState* state) override;
  Status OnArrowBatchFetched(long offheap_consumed_bytes) override;
  /// Removes global references.
  void Close(RuntimeState* state) override;

 protected:
  Status OffheapTrackAllocation(long bytes);
  void OffheapTrackFree();
 private:
  /// Global class references created with JniUtil.
  inline static jclass paimon_jni_scanner_cl_ = nullptr;

  /// Method references created with JniUtil.
  inline static jmethodID paimon_jni_scanner_ctor_ = nullptr;
  inline static jmethodID paimon_jni_scanner_scan_table_ = nullptr;
  inline static jmethodID paimon_jni_scanner_get_next_ = nullptr;
  inline static jmethodID paimon_jni_scanner_get_profile_stats_ = nullptr;
  inline static jmethodID paimon_jni_scanner_close_ = nullptr;

  /// Copies total rows and peak Arrow off-heap from the Java scanner into the profile.
  /// Called before close() so the allocator peak is still available.
  void UpdateProfileStats(JNIEnv* env);

  /// Time spent constructing the Java scanner and creating the Paimon reader.
  RuntimeProfile::Counter* create_reader_timer_ = nullptr;
  /// Time spent in PaimonJniScanner.GetNextBatch().
  RuntimeProfile::Counter* read_timer_ = nullptr;
  RuntimeProfile::Counter* num_splits_counter_ = nullptr;
  RuntimeProfile::Counter* num_batches_counter_ = nullptr;
  RuntimeProfile::Counter* num_rows_counter_ = nullptr;
  RuntimeProfile::Counter* peak_offheap_bytes_counter_ = nullptr;

 protected:
  /// The Paimon table scan parameters.
  // Paimon scan param.
  TPaimonJniScanParam paimon_jni_scan_param_;
  // thrift serialized bytes of paimon table scan
  // param.
  std::string paimon_jni_scan_param_serialized_;

  /// Paimon scanner Java object, it helps preparing the  table and
  /// executes an Paimon table scan. Allows the ScanNode to fetch the row batch from
  /// the Java Off Heap.
  jobject j_jni_scanner_ = nullptr;
  /// MemTracker for tracing arrow used JVM offheap memory.
  /// Initialized in Prepare(). Owned by RuntimeState.
  std::unique_ptr<MemTracker> arrow_batch_mem_tracker_;
    /// last consumed offheap bytes for arrow batch
  long paimon_last_arrow_record_batch_consumed_bytes_ = 0;
  std::string DebugString();
};

inline Status PaimonJniScanner::OffheapTrackAllocation(long consumed_bytes) {
  if (consumed_bytes > 0) {
    if (arrow_batch_mem_tracker_->TryConsume(consumed_bytes)) {
      paimon_last_arrow_record_batch_consumed_bytes_ = consumed_bytes;
      return Status::OK();
    } else {
      return Status::MemLimitExceeded("Arrow batch size exceed the mem limit.");
    }
  } else {
    return Status::OK();
  }
}

inline void PaimonJniScanner::OffheapTrackFree() {
  if (paimon_last_arrow_record_batch_consumed_bytes_ > 0) {
    arrow_batch_mem_tracker_->Release(paimon_last_arrow_record_batch_consumed_bytes_);
    paimon_last_arrow_record_batch_consumed_bytes_ = 0;
  }
}
} // namespace impala

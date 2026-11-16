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

#include <atomic>
#include <cstdint>
#include <mutex>

#include <paimon/memory/memory_pool.h>

namespace impala {

class MemTracker;

/// paimon::MemoryPool that charges all allocations to an Impala MemTracker.
///
/// Allocations never fail because of the tracker's limit: paimon-cpp does not handle
/// allocation failures consistently, so the owner must check the tracker's limits
/// between calls into paimon-cpp instead. Allocation only fails, with std::bad_alloc,
/// when the system allocator fails.
///
/// Thread-safe: paimon-cpp may allocate and free on its own threads. Memory may also
/// be freed after the owner is done with the tracker (for example by Arrow buffers that
/// outlive the reader), so the owner must call Detach() before closing the tracker.
class ImpalaPaimonMemoryPool : public paimon::MemoryPool {
 public:
  explicit ImpalaPaimonMemoryPool(MemTracker* mem_tracker);

  using paimon::MemoryPool::Free;

  void* Malloc(uint64_t size, uint64_t alignment = 0) override;
  void* Realloc(
      void* p, size_t old_size, size_t new_size, uint64_t alignment = 0) override;
  void Free(void* p, uint64_t size) override;
  uint64_t CurrentUsage() const override { return current_usage_.load(); }
  uint64_t MaxMemoryUsage() const override { return peak_usage_.load(); }

  /// Releases everything charged to the tracker and stops charging it. Returns the
  /// number of bytes that were still allocated.
  int64_t Detach();

 private:
  void Consume(int64_t bytes);
  void Release(int64_t bytes);

  /// Protects 'mem_tracker_' and 'tracked_bytes_' so that Detach() can't race with a
  /// concurrent Consume() or Release().
  std::mutex lock_;
  MemTracker* mem_tracker_;
  int64_t tracked_bytes_ = 0;

  std::atomic<int64_t> current_usage_{0};
  std::atomic<int64_t> peak_usage_{0};
};

} // namespace impala

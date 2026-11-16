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

#include "exec/paimon/impala-paimon-memory-pool.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <new>

#include <glog/logging.h>

#include "runtime/mem-tracker.h"

namespace impala {

/// Same default alignment as paimon-cpp's own pool.
static constexpr uint64_t DEFAULT_ALIGNMENT = 64;

ImpalaPaimonMemoryPool::ImpalaPaimonMemoryPool(MemTracker* mem_tracker)
  : mem_tracker_(mem_tracker) {
  DCHECK(mem_tracker != nullptr);
}

void* ImpalaPaimonMemoryPool::Malloc(uint64_t size, uint64_t alignment) {
  void* ptr = nullptr;
  if (posix_memalign(&ptr, alignment == 0 ? DEFAULT_ALIGNMENT : alignment, size) != 0) {
    throw std::bad_alloc();
  }
  Consume(size);
  return ptr;
}

void* ImpalaPaimonMemoryPool::Realloc(
    void* p, size_t old_size, size_t new_size, uint64_t alignment) {
  if (p == nullptr) return Malloc(new_size, alignment);
  if (new_size == old_size) return p;
  void* new_ptr = Malloc(new_size, alignment);
  memcpy(new_ptr, p, std::min(old_size, new_size));
  Free(p, old_size);
  return new_ptr;
}

void ImpalaPaimonMemoryPool::Free(void* p, uint64_t size) {
  if (p == nullptr) return;
  std::free(p);
  Release(size);
}

int64_t ImpalaPaimonMemoryPool::Detach() {
  std::lock_guard<std::mutex> l(lock_);
  if (mem_tracker_ != nullptr) {
    mem_tracker_->Release(tracked_bytes_);
    mem_tracker_ = nullptr;
  }
  int64_t remaining = tracked_bytes_;
  tracked_bytes_ = 0;
  return remaining;
}

void ImpalaPaimonMemoryPool::Consume(int64_t bytes) {
  int64_t usage = current_usage_.fetch_add(bytes) + bytes;
  int64_t peak = peak_usage_.load();
  while (usage > peak && !peak_usage_.compare_exchange_weak(peak, usage)) {
  }
  std::lock_guard<std::mutex> l(lock_);
  if (mem_tracker_ == nullptr) return;
  mem_tracker_->Consume(bytes);
  tracked_bytes_ += bytes;
}

void ImpalaPaimonMemoryPool::Release(int64_t bytes) {
  current_usage_.fetch_sub(bytes);
  std::lock_guard<std::mutex> l(lock_);
  if (mem_tracker_ == nullptr) return;
  DCHECK_LE(bytes, tracked_bytes_);
  mem_tracker_->Release(bytes);
  tracked_bytes_ -= bytes;
}

} // namespace impala

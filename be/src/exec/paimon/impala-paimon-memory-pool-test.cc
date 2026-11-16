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

#include <cstdint>
#include <cstring>

#include "runtime/mem-tracker.h"
#include "testutil/gtest-util.h"

#include "common/names.h"

namespace impala {

TEST(ImpalaPaimonMemoryPoolTest, TracksAllocations) {
  MemTracker tracker;
  ImpalaPaimonMemoryPool pool(&tracker);

  void* a = pool.Malloc(100);
  void* b = pool.Malloc(200, 128);
  ASSERT_NE(a, nullptr);
  ASSERT_NE(b, nullptr);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(a) % 64, 0);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(b) % 128, 0);
  EXPECT_EQ(tracker.consumption(), 300);
  EXPECT_EQ(pool.CurrentUsage(), 300);

  pool.Free(a, 100);
  EXPECT_EQ(tracker.consumption(), 200);
  pool.Free(b, 200, 128);
  EXPECT_EQ(tracker.consumption(), 0);
  EXPECT_EQ(pool.CurrentUsage(), 0);
  EXPECT_EQ(pool.MaxMemoryUsage(), 300);
  EXPECT_EQ(pool.Detach(), 0);
}

TEST(ImpalaPaimonMemoryPoolTest, Realloc) {
  MemTracker tracker;
  ImpalaPaimonMemoryPool pool(&tracker);

  char* p = static_cast<char*>(pool.Realloc(nullptr, 0, 16));
  ASSERT_NE(p, nullptr);
  memcpy(p, "0123456789abcdef", 16);
  EXPECT_EQ(tracker.consumption(), 16);

  p = static_cast<char*>(pool.Realloc(p, 16, 64));
  EXPECT_EQ(memcmp(p, "0123456789abcdef", 16), 0);
  EXPECT_EQ(tracker.consumption(), 64);

  p = static_cast<char*>(pool.Realloc(p, 64, 8));
  EXPECT_EQ(memcmp(p, "01234567", 8), 0);
  EXPECT_EQ(tracker.consumption(), 8);

  pool.Free(p, 8);
  EXPECT_EQ(tracker.consumption(), 0);
}

TEST(ImpalaPaimonMemoryPoolTest, ExceedingLimitDoesNotFail) {
  MemTracker tracker(10);
  ImpalaPaimonMemoryPool pool(&tracker);

  void* p = pool.Malloc(100);
  ASSERT_NE(p, nullptr);
  EXPECT_EQ(tracker.consumption(), 100);
  EXPECT_TRUE(tracker.LimitExceeded(MemLimit::HARD));
  pool.Free(p, 100);
  EXPECT_FALSE(tracker.LimitExceeded(MemLimit::HARD));
}

TEST(ImpalaPaimonMemoryPoolTest, FreeAfterDetach) {
  MemTracker tracker;
  ImpalaPaimonMemoryPool pool(&tracker);

  void* a = pool.Malloc(100);
  EXPECT_EQ(pool.Detach(), 100);
  EXPECT_EQ(tracker.consumption(), 0);

  // Frees and allocations after Detach() no longer touch the tracker.
  void* b = pool.Malloc(50);
  pool.Free(a, 100);
  pool.Free(b, 50);
  EXPECT_EQ(tracker.consumption(), 0);
  EXPECT_EQ(pool.CurrentUsage(), 0);
  EXPECT_EQ(pool.Detach(), 0);
}

} // namespace impala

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

#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include <paimon/status.h>

#include "common/status.h"
#include "util/thread-pool.h"

namespace impala {

namespace io {
class ScanRange;
}

/// Completes IoMgr scan ranges started by ImpalaPaimonInputStream::ReadAsync.
/// Workers block in ScanRange::GetNext() until DiskIoMgr fills the client buffer, then
/// invoke the paimon callback. Owned by PaimonNativeScanner; must outlive every stream
/// that offers work to it, and DrainAndShutdown() must run before those streams are
/// destroyed.
class PaimonAsyncReadCompleter {
 public:
  /// One outstanding ReadAsync: 'range' was started with BufferOpts::ReadInto into the
  /// caller's buffer. 'callback' runs on a completion thread (or the submitter if Offer
  /// fails after shutdown).
  struct Request {
    io::ScanRange* range = nullptr;
    int64_t expected_len = 0;
    std::string path;
    std::function<void(paimon::Status)> callback;
  };

  PaimonAsyncReadCompleter() = default;
  ~PaimonAsyncReadCompleter();

  /// Creates 'num_threads' workers with a work queue of 'queue_size'.
  Status Init(int num_threads, int queue_size);

  /// Enqueues 'request' for a worker to GetNext() and invoke the callback. Returns false
  /// if the pool has been shut down; the caller must then Complete() the request itself.
  bool Offer(Request request);

  /// Waits for queued work, shuts the pool down, and joins workers. Safe if Init() was
  /// never called.
  void DrainAndShutdown();

  /// Blocks in GetNext() on 'request.range', returns the buffer, and invokes the
  /// callback. Used by pool workers and by ReadAsync when Offer() fails.
  static void Complete(const Request& request);

 private:
  void Worker(int thread_id, const Request& request);

  std::unique_ptr<ThreadPool<Request>> pool_;
};

} // namespace impala

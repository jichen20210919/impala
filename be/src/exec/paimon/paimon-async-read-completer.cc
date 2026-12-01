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

#include "exec/paimon/paimon-async-read-completer.h"

#include "exec/paimon/paimon-native-util.h"
#include "runtime/io/request-ranges.h"

#include "common/names.h"

using impala::io::BufferDescriptor;
using impala::io::ScanRange;

namespace impala {

PaimonAsyncReadCompleter::~PaimonAsyncReadCompleter() { DrainAndShutdown(); }

Status PaimonAsyncReadCompleter::Init(int num_threads, int queue_size) {
  DCHECK(pool_ == nullptr);
  DCHECK_GT(num_threads, 0);
  DCHECK_GT(queue_size, 0);
  pool_.reset(new ThreadPool<Request>("paimon-async-read", "completer", num_threads,
      queue_size, [this](int thread_id, const Request& request) {
        Worker(thread_id, request);
      }));
  return pool_->Init();
}

bool PaimonAsyncReadCompleter::Offer(Request request) {
  DCHECK(request.range != nullptr);
  DCHECK(request.callback);
  // After DrainAndShutdown(), late callers complete the range on their own thread.
  if (pool_ == nullptr) return false;
  return pool_->Offer(std::move(request));
}

void PaimonAsyncReadCompleter::DrainAndShutdown() {
  if (pool_ == nullptr) return;
  pool_->DrainAndShutdown();
  pool_.reset();
}

void PaimonAsyncReadCompleter::Worker(int /*thread_id*/, const Request& request) {
  Complete(request);
}

void PaimonAsyncReadCompleter::Complete(const Request& request) {
  DCHECK(request.range != nullptr);
  DCHECK(request.callback);
  unique_ptr<BufferDescriptor> io_buffer;
  Status status = request.range->GetNext(&io_buffer);
  int64_t bytes_read = 0;
  if (io_buffer != nullptr) {
    bytes_read = io_buffer->len();
    request.range->ReturnBuffer(std::move(io_buffer));
  }
  if (!status.ok()) {
    request.callback(ToPaimonStatus(status));
  } else if (bytes_read != request.expected_len) {
    request.callback(paimon::Status::IOError("Short read of ", bytes_read, " bytes, ",
        request.expected_len, " expected, of ", request.path));
  } else {
    request.callback(paimon::Status::OK());
  }
}

} // namespace impala

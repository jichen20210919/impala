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

#include "exec/paimon/impala-paimon-input-stream.h"

#include <atomic>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <string>
#include <sys/stat.h>
#include <vector>

#include <boost/filesystem.hpp>
#include <boost/thread.hpp>

#include "exec/paimon/paimon-async-read-completer.h"
#include "runtime/io/disk-io-mgr.h"
#include "runtime/io/request-context.h"
#include "runtime/io/request-ranges.h"
#include "runtime/test-env.h"
#include "testutil/gtest-util.h"
#include "util/condition-variable.h"
#include "util/time.h"

#include "common/names.h"

using impala::io::BufferOpts;
using impala::io::DiskIoMgr;
using impala::io::RequestContext;

namespace impala {

namespace {

void CreateTempFile(const string& path, const string& data) {
  FILE* file = fopen(path.c_str(), "w");
  ASSERT_TRUE(file != nullptr);
  ASSERT_EQ(fwrite(data.data(), 1, data.size(), file), data.size());
  ASSERT_EQ(fclose(file), 0);
}

int64_t FileMtimeMs(const string& path) {
  struct stat stat_val;
  EXPECT_EQ(stat(path.c_str(), &stat_val), 0);
  return std::max<int64_t>(1, static_cast<int64_t>(stat_val.st_mtime) * 1000);
}

/// Waits until 'done' is true or 'timeout_us' elapses.
bool WaitUntil(mutex* lock, ConditionVariable* cv, const bool* done, int64_t timeout_us) {
  unique_lock<mutex> l(*lock);
  while (!*done) {
    if (!cv->WaitFor(l, timeout_us)) return false;
  }
  return true;
}

} // namespace

class ImpalaPaimonInputStreamTest : public ::testing::Test {
 protected:
  void SetUp() override {
    test_env_.reset(new TestEnv());
    ASSERT_OK(test_env_->Init());
    io_mgr_ = test_env_->exec_env()->disk_io_mgr();
    reader_ = io_mgr_->RegisterContext();
    completer_.reset(new PaimonAsyncReadCompleter());
    ASSERT_OK(completer_->Init(4, 64));

    tmp_dir_ = boost::filesystem::temp_directory_path()
        / boost::filesystem::unique_path("paimon-input-stream-%%%%");
    boost::filesystem::create_directories(tmp_dir_);
    file_path_ = (tmp_dir_ / "data.bin").string();
    data_ = "the quick brown fox jumped over the lazy dog";
    CreateTempFile(file_path_, data_);
    mtime_ms_ = FileMtimeMs(file_path_);
  }

  void TearDown() override {
    if (completer_ != nullptr) completer_->DrainAndShutdown();
    completer_.reset();
    if (reader_ != nullptr) {
      io_mgr_->UnregisterContext(reader_.get());
      reader_.reset();
    }
    boost::system::error_code ec;
    boost::filesystem::remove_all(tmp_dir_, ec);
    test_env_.reset();
  }

  unique_ptr<ImpalaPaimonInputStream> NewStream() {
    return make_unique<ImpalaPaimonInputStream>(reader_.get(), file_path_, nullptr,
        static_cast<int64_t>(data_.size()), mtime_ms_, BufferOpts::NO_CACHING,
        completer_.get());
  }

  unique_ptr<TestEnv> test_env_;
  DiskIoMgr* io_mgr_ = nullptr;
  unique_ptr<RequestContext> reader_;
  unique_ptr<PaimonAsyncReadCompleter> completer_;
  boost::filesystem::path tmp_dir_;
  string file_path_;
  string data_;
  int64_t mtime_ms_ = 1;
};

TEST_F(ImpalaPaimonInputStreamTest, SyncRead) {
  unique_ptr<ImpalaPaimonInputStream> stream = NewStream();
  vector<char> buffer(data_.size());
  paimon::Result<int64_t> bytes =
      stream->Read(buffer.data(), buffer.size(), /*offset=*/0);
  ASSERT_TRUE(bytes.ok()) << bytes.status().ToString();
  EXPECT_EQ(bytes.value(), data_.size());
  EXPECT_EQ(string(buffer.data(), buffer.size()), data_);
}

TEST_F(ImpalaPaimonInputStreamTest, ConcurrentReadAsync) {
  unique_ptr<ImpalaPaimonInputStream> stream = NewStream();
  const int num_reads = 8;
  vector<vector<char>> buffers(num_reads, vector<char>(data_.size()));
  vector<paimon::Status> statuses(num_reads, paimon::Status::OK());
  std::atomic<int> callbacks_on_other_thread{0};
  mutex lock;
  ConditionVariable cv;
  int remaining = num_reads;
  const thread::id submitter = boost::this_thread::get_id();

  for (int i = 0; i < num_reads; ++i) {
    stream->ReadAsync(buffers[i].data(), buffers[i].size(), /*offset=*/0,
        [&, i](paimon::Status status) {
          if (boost::this_thread::get_id() != submitter) {
            callbacks_on_other_thread.fetch_add(1);
          }
          statuses[i] = std::move(status);
          unique_lock<mutex> l(lock);
          --remaining;
          cv.NotifyOne();
        });
  }

  {
    unique_lock<mutex> l(lock);
    while (remaining > 0) {
      ASSERT_TRUE(cv.WaitFor(l, 30 * MICROS_PER_SEC))
          << "timed out waiting for ReadAsync callbacks, remaining=" << remaining;
    }
  }

  EXPECT_EQ(callbacks_on_other_thread.load(), num_reads);
  for (int i = 0; i < num_reads; ++i) {
    ASSERT_TRUE(statuses[i].ok()) << statuses[i].ToString();
    EXPECT_EQ(string(buffers[i].data(), buffers[i].size()), data_);
  }
}

TEST_F(ImpalaPaimonInputStreamTest, CancelDuringInflightReadAsync) {
  // Large enough that cancel can race with disk completion; still correct if the
  // read finishes first.
  const int64_t file_size = 4 * 1024 * 1024;
  string large_path = (tmp_dir_ / "large.bin").string();
  {
    FILE* file = fopen(large_path.c_str(), "w");
    ASSERT_TRUE(file != nullptr);
    vector<char> chunk(64 * 1024, 'x');
    for (int64_t written = 0; written < file_size; written += chunk.size()) {
      ASSERT_EQ(fwrite(chunk.data(), 1, chunk.size(), file), chunk.size());
    }
    ASSERT_EQ(fclose(file), 0);
  }
  ImpalaPaimonInputStream large_stream(reader_.get(), large_path, nullptr, file_size,
      FileMtimeMs(large_path), BufferOpts::NO_CACHING, completer_.get());

  mutex lock;
  ConditionVariable cv;
  bool callback_done = false;
  paimon::Status callback_status = paimon::Status::OK();
  vector<char> buffer(file_size);

  large_stream.ReadAsync(buffer.data(), buffer.size(), /*offset=*/0,
      [&](paimon::Status status) {
        unique_lock<mutex> l(lock);
        callback_status = std::move(status);
        callback_done = true;
        cv.NotifyOne();
      });

  // Give the range a moment to enter the IoMgr queue, then cancel.
  SleepForMs(1);
  reader_->Cancel();

  ASSERT_TRUE(WaitUntil(&lock, &cv, &callback_done, 30 * MICROS_PER_SEC));
  // Either the read completed before cancel, or GetNext() returned cancelled.
  if (!callback_status.ok()) {
    EXPECT_TRUE(callback_status.IsCancelled()) << callback_status.ToString();
  }
}

} // namespace impala

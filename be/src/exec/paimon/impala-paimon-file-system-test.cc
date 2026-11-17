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

#include "exec/paimon/impala-paimon-file-system.h"

#include <cstdlib>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include <boost/filesystem.hpp>

#include "runtime/exec-env.h"
#include "runtime/io/disk-io-mgr.h"
#include "runtime/io/request-context.h"
#include "runtime/io/request-ranges.h"
#include "runtime/test-env.h"
#include "testutil/gtest-util.h"

#include "common/names.h"

using impala::io::BufferOpts;
using impala::io::RequestContext;

namespace impala {

static constexpr int64_t FILE_LEN = 10000;

class ImpalaPaimonFileSystemTest : public testing::Test {
 protected:
  void SetUp() override {
    test_env_.reset(new TestEnv());
    ASSERT_OK(test_env_->Init());
    reader_context_ = ExecEnv::GetInstance()->disk_io_mgr()->RegisterContext();
    fs_.reset(new ImpalaPaimonFileSystem(reader_context_.get(), BufferOpts::NO_CACHING));

    char dir_template[] = "/tmp/impala-paimon-fs-test-XXXXXX";
    ASSERT_TRUE(mkdtemp(dir_template) != nullptr);
    local_dir_ = dir_template;
    boost::filesystem::create_directory(local_dir_ + "/sub");
    std::ofstream out(local_dir_ + "/data.bin", std::ios::binary);
    for (int64_t i = 0; i < FILE_LEN; ++i) out.put(ByteAt(i));
    out.close();
    dir_ = "file://" + local_dir_;
    file_ = dir_ + "/data.bin";
  }

  void TearDown() override {
    fs_.reset();
    ExecEnv::GetInstance()->disk_io_mgr()->UnregisterContext(reader_context_.get());
    reader_context_.reset();
    test_env_.reset();
    boost::filesystem::remove_all(local_dir_);
  }

  static char ByteAt(int64_t offset) { return static_cast<char>(offset % 251); }

  /// Checks that 'buffer' holds the 'len' bytes of the test file at 'offset'.
  static void ExpectFileBytes(const char* buffer, int64_t offset, int64_t len) {
    for (int64_t i = 0; i < len; ++i) {
      ASSERT_EQ(ByteAt(offset + i), buffer[i]) << "at offset " << offset + i;
    }
  }

  unique_ptr<paimon::InputStream> OpenFile() {
    auto stream = fs_->Open(file_);
    EXPECT_TRUE(stream.ok()) << stream.status().ToString();
    return std::move(stream).value();
  }

  scoped_ptr<TestEnv> test_env_;
  unique_ptr<RequestContext> reader_context_;
  unique_ptr<ImpalaPaimonFileSystem> fs_;
  string local_dir_;
  string dir_;
  string file_;
};

TEST_F(ImpalaPaimonFileSystemTest, Metadata) {
  auto exists = fs_->Exists(file_);
  ASSERT_TRUE(exists.ok());
  EXPECT_TRUE(exists.value());
  exists = fs_->Exists(dir_ + "/missing");
  ASSERT_TRUE(exists.ok());
  EXPECT_FALSE(exists.value());

  auto status = fs_->GetFileStatus(file_);
  ASSERT_TRUE(status.ok()) << status.status().ToString();
  EXPECT_FALSE(status.value().IsDir());
  EXPECT_EQ(FILE_LEN, status.value().GetLen());
  EXPECT_GT(status.value().GetModificationTime(), 0);
  EXPECT_TRUE(fs_->GetFileStatus(dir_ + "/missing").status().IsNotExist());
  EXPECT_TRUE(fs_->Open(dir_ + "/missing").status().IsNotExist());
  EXPECT_TRUE(fs_->Open(dir_).status().IsInvalid());

  vector<paimon::FileStatus> statuses;
  ASSERT_TRUE(fs_->ListFileStatus(dir_, &statuses).ok());
  ASSERT_EQ(2, statuses.size());
  int num_dirs = 0;
  for (const auto& s : statuses) {
    if (s.IsDir()) {
      ++num_dirs;
      EXPECT_TRUE(s.GetPath().size() >= 4
          && s.GetPath().compare(s.GetPath().size() - 4, 4, "/sub") == 0)
          << s.GetPath();
    } else {
      EXPECT_EQ(FILE_LEN, s.GetLen());
    }
  }
  EXPECT_EQ(1, num_dirs);

  vector<paimon::BasicFileStatus> basic_statuses;
  ASSERT_TRUE(fs_->ListDir(dir_, &basic_statuses).ok());
  EXPECT_EQ(2, basic_statuses.size());
  basic_statuses.clear();
  ASSERT_TRUE(fs_->ListDir(dir_ + "/sub", &basic_statuses).ok());
  EXPECT_EQ(0, basic_statuses.size());
  // Missing directories list as empty, matching paimon-cpp LocalFileSystem.
  statuses.clear();
  ASSERT_TRUE(fs_->ListFileStatus(dir_ + "/missing", &statuses).ok());
  EXPECT_TRUE(statuses.empty());
  basic_statuses.clear();
  ASSERT_TRUE(fs_->ListDir(dir_ + "/missing", &basic_statuses).ok());
  EXPECT_TRUE(basic_statuses.empty());
}

TEST_F(ImpalaPaimonFileSystemTest, SyncRead) {
  unique_ptr<paimon::InputStream> stream = OpenFile();
  ASSERT_TRUE(stream != nullptr);
  EXPECT_EQ(FILE_LEN, stream->Length().value());

  vector<char> buffer(FILE_LEN);
  auto bytes_read = stream->Read(buffer.data(), 100);
  ASSERT_TRUE(bytes_read.ok()) << bytes_read.status().ToString();
  EXPECT_EQ(100, bytes_read.value());
  ExpectFileBytes(buffer.data(), 0, 100);
  EXPECT_EQ(100, stream->GetPos().value());
  bytes_read = stream->Read(buffer.data(), 50);
  ASSERT_TRUE(bytes_read.ok());
  ExpectFileBytes(buffer.data(), 100, 50);

  // Positional reads don't move the stream position.
  bytes_read = stream->Read(buffer.data(), 1000, 5000);
  ASSERT_TRUE(bytes_read.ok());
  EXPECT_EQ(1000, bytes_read.value());
  ExpectFileBytes(buffer.data(), 5000, 1000);
  EXPECT_EQ(150, stream->GetPos().value());

  ASSERT_TRUE(stream->Seek(-10, paimon::FS_SEEK_END).ok());
  EXPECT_EQ(FILE_LEN - 10, stream->GetPos().value());
  // Reads are truncated at the end of the file.
  bytes_read = stream->Read(buffer.data(), 100);
  ASSERT_TRUE(bytes_read.ok());
  EXPECT_EQ(10, bytes_read.value());
  ExpectFileBytes(buffer.data(), FILE_LEN - 10, 10);
  bytes_read = stream->Read(buffer.data(), 100);
  ASSERT_TRUE(bytes_read.ok());
  EXPECT_EQ(0, bytes_read.value());

  ASSERT_TRUE(stream->Seek(10, paimon::FS_SEEK_SET).ok());
  ASSERT_TRUE(stream->Seek(5, paimon::FS_SEEK_CUR).ok());
  EXPECT_EQ(15, stream->GetPos().value());
  EXPECT_TRUE(stream->Seek(FILE_LEN + 1, paimon::FS_SEEK_SET).IsInvalid());
  EXPECT_TRUE(stream->Seek(-1, paimon::FS_SEEK_SET).IsInvalid());
  EXPECT_TRUE(stream->Read(buffer.data(), 10, FILE_LEN + 1).status().IsInvalid());

  bytes_read = stream->Read(buffer.data(), FILE_LEN, 0);
  ASSERT_TRUE(bytes_read.ok());
  EXPECT_EQ(FILE_LEN, bytes_read.value());
  ExpectFileBytes(buffer.data(), 0, FILE_LEN);
  EXPECT_TRUE(stream->Close().ok());
}

TEST_F(ImpalaPaimonFileSystemTest, AsyncRead) {
  unique_ptr<paimon::InputStream> stream = OpenFile();
  ASSERT_TRUE(stream != nullptr);
  vector<char> buffer(FILE_LEN);
  paimon::Status result = paimon::Status::UnknownError("callback not called");
  stream->ReadAsync(buffer.data(), 2000, 3000,
      [&result](paimon::Status status) { result = status; });
  ASSERT_TRUE(result.ok()) << result.ToString();
  ExpectFileBytes(buffer.data(), 3000, 2000);

  // A range past the end of the file is a short read, which is an error for async
  // reads.
  result = paimon::Status::UnknownError("callback not called");
  stream->ReadAsync(buffer.data(), 100, FILE_LEN - 10,
      [&result](paimon::Status status) { result = status; });
  EXPECT_TRUE(result.IsIOError()) << result.ToString();
}

TEST_F(ImpalaPaimonFileSystemTest, Cancellation) {
  unique_ptr<paimon::InputStream> stream = OpenFile();
  ASSERT_TRUE(stream != nullptr);
  reader_context_->Cancel();
  vector<char> buffer(100);
  EXPECT_TRUE(stream->Read(buffer.data(), 100).status().IsCancelled());
  paimon::Status result;
  stream->ReadAsync(buffer.data(), 100, 0,
      [&result](paimon::Status status) { result = status; });
  EXPECT_TRUE(result.IsCancelled()) << result.ToString();
}

TEST_F(ImpalaPaimonFileSystemTest, Write) {
  const string new_dir = dir_ + "/newdir/nested";
  ASSERT_TRUE(fs_->Mkdirs(new_dir).ok());
  EXPECT_TRUE(boost::filesystem::is_directory(local_dir_ + "/newdir/nested"));

  const string new_file = new_dir + "/new.bin";
  const string content = "paimon native write";
  {
    auto stream = fs_->Create(new_file, /*overwrite=*/false);
    ASSERT_TRUE(stream.ok()) << stream.status().ToString();
    unique_ptr<paimon::OutputStream> out = std::move(stream).value();
    auto written = out->Write(content.data(), 6);
    ASSERT_TRUE(written.ok()) << written.status().ToString();
    EXPECT_EQ(6, written.value());
    written = out->Write(content.data() + 6, content.size() - 6);
    ASSERT_TRUE(written.ok());
    EXPECT_EQ(content.size(), out->GetPos().value());
    EXPECT_TRUE(out->Flush().ok());
    EXPECT_TRUE(out->Close().ok());
    EXPECT_TRUE(out->Close().ok());
  }
  EXPECT_TRUE(fs_->Create(new_file, /*overwrite=*/false).status().IsExist());

  string read_back;
  ASSERT_TRUE(fs_->ReadFile(new_file, &read_back).ok());
  EXPECT_EQ(content, read_back);

  // Overwriting must not return the cached length of the old file.
  const string shorter = "short";
  ASSERT_TRUE(fs_->WriteFile(new_file, shorter, /*overwrite=*/true).ok());
  ASSERT_TRUE(fs_->ReadFile(new_file, &read_back).ok());
  EXPECT_EQ(shorter, read_back);

  const string renamed = new_dir + "/renamed.bin";
  ASSERT_TRUE(fs_->Rename(new_file, renamed).ok());
  EXPECT_FALSE(fs_->Exists(new_file).value());
  EXPECT_TRUE(fs_->Exists(renamed).value());

  ASSERT_TRUE(fs_->Delete(renamed, /*recursive=*/false).ok());
  EXPECT_FALSE(fs_->Exists(renamed).value());
  // Deleting a missing path succeeds.
  EXPECT_TRUE(fs_->Delete(renamed, /*recursive=*/false).ok());
  ASSERT_TRUE(fs_->Delete(dir_ + "/newdir", /*recursive=*/true).ok());
  EXPECT_FALSE(boost::filesystem::exists(local_dir_ + "/newdir"));
  EXPECT_TRUE(boost::filesystem::exists(local_dir_ + "/data.bin"));
}

} // namespace impala

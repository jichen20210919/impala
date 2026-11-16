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

#include <algorithm>
#include <cerrno>

#include "common/object-pool.h"
#include "common/status.h"
#include "runtime/hdfs-fs-cache.h"
#include "runtime/io/request-context.h"
#include "runtime/io/request-ranges.h"
#include "util/hdfs-util.h"

#include "common/names.h"

using impala::io::BufferDescriptor;
using impala::io::BufferOpts;
using impala::io::RequestContext;
using impala::io::ScanRange;

namespace impala {

namespace {

paimon::Status ToPaimonStatus(const Status& status) {
  DCHECK(!status.ok());
  if (status.IsCancelled()) return paimon::Status::Cancelled(status.GetDetail());
  return paimon::Status::IOError(status.GetDetail());
}

/// libhdfs reports modification times in seconds.
int64_t ToMtimeMs(tTime last_mod_secs) {
  return std::max<int64_t>(1, static_cast<int64_t>(last_mod_secs) * 1000);
}

/// Input stream that reads each requested byte range with an IoMgr scan range that
/// reads directly into the caller's buffer.
class ImpalaPaimonInputStream : public paimon::InputStream {
 public:
  ImpalaPaimonInputStream(RequestContext* reader_context, string path, hdfsFS fs,
      int64_t length, int64_t mtime_ms, int cache_options)
    : reader_context_(reader_context),
      path_(std::move(path)),
      fs_(fs),
      length_(length),
      mtime_ms_(mtime_ms),
      cache_options_(cache_options) {}

  ~ImpalaPaimonInputStream() override { range_pool_.Clear(); }

  paimon::Status Seek(int64_t offset, paimon::SeekOrigin origin) override {
    int64_t new_pos;
    switch (origin) {
      case paimon::FS_SEEK_SET: new_pos = offset; break;
      case paimon::FS_SEEK_CUR: new_pos = pos_ + offset; break;
      case paimon::FS_SEEK_END: new_pos = length_ + offset; break;
      default: return paimon::Status::Invalid("Invalid seek origin for ", path_);
    }
    if (new_pos < 0 || new_pos > length_) {
      return paimon::Status::Invalid("Seek to ", new_pos, " out of bounds for ", path_,
          " of length ", length_);
    }
    pos_ = new_pos;
    return paimon::Status::OK();
  }

  paimon::Result<int64_t> GetPos() const override { return pos_; }

  paimon::Result<int64_t> Read(char* buffer, int64_t size) override {
    paimon::Result<int64_t> bytes_read = ReadAt(buffer, size, pos_);
    if (bytes_read.ok()) pos_ += bytes_read.value();
    return bytes_read;
  }

  paimon::Result<int64_t> Read(char* buffer, int64_t size, int64_t offset) override {
    return ReadAt(buffer, size, offset);
  }

  void ReadAsync(char* buffer, int64_t size, int64_t offset,
      std::function<void(paimon::Status)>&& callback) override {
    // TODO: issue the scan range without blocking once paimon-cpp runs on an Impala
    // executor.
    paimon::Result<int64_t> bytes_read = ReadAt(buffer, size, offset);
    if (!bytes_read.ok()) {
      callback(bytes_read.status());
    } else if (bytes_read.value() != size) {
      callback(paimon::Status::IOError("Short read of ", bytes_read.value(), " bytes, ",
          size, " requested, at offset ", offset, " of ", path_));
    } else {
      callback(paimon::Status::OK());
    }
  }

  paimon::Result<string> GetUri() const override { return path_; }

  paimon::Result<int64_t> Length() const override { return length_; }

  paimon::Status Close() override { return paimon::Status::OK(); }

 private:
  /// Reads up to 'size' bytes at 'offset'. Returns the number of bytes read, which is
  /// smaller than 'size' only at the end of the file.
  paimon::Result<int64_t> ReadAt(char* buffer, int64_t size, int64_t offset) {
    if (size < 0 || offset < 0 || offset > length_) {
      return paimon::Status::Invalid("Invalid read of ", size, " bytes at offset ",
          offset, " of ", path_, " with length ", length_);
    }
    const int64_t len = std::min(size, length_ - offset);
    if (len == 0) return static_cast<int64_t>(0);

    ScanRange* range = ScanRange::AllocateScanRange(&range_pool_,
        ScanRange::FileInfo{path_.c_str(), fs_, mtime_ms_}, len, offset, {}, nullptr,
        /*disk_id=*/-1, /*expected_local=*/false,
        BufferOpts::ReadInto(reinterpret_cast<uint8_t*>(buffer), len, cache_options_));
    bool needs_buffers;
    Status status = reader_context_->StartScanRange(range, &needs_buffers);
    DCHECK(!status.ok() || !needs_buffers) << "Already provided a buffer";
    unique_ptr<BufferDescriptor> io_buffer;
    if (status.ok()) status = range->GetNext(&io_buffer);
    int64_t bytes_read = 0;
    if (io_buffer != nullptr) {
      bytes_read = io_buffer->len();
      range->ReturnBuffer(std::move(io_buffer));
    }
    if (!status.ok()) return ToPaimonStatus(status);
    if (bytes_read != len) {
      return paimon::Status::IOError("Short read of ", bytes_read, " bytes, ", len,
          " expected, at offset ", offset, " of ", path_);
    }
    return bytes_read;
  }

  RequestContext* const reader_context_;
  const string path_;
  const hdfsFS fs_;
  const int64_t length_;
  const int64_t mtime_ms_;
  const int cache_options_;
  int64_t pos_ = 0;
  /// Owns the scan ranges issued by this stream. Released when the stream is destroyed.
  ObjectPool range_pool_;
};

} // namespace

ImpalaPaimonFileSystem::ImpalaPaimonFileSystem(
    RequestContext* reader_context, int cache_options)
  : reader_context_(reader_context), cache_options_(cache_options) {
  DCHECK(reader_context_ != nullptr);
  DCHECK_EQ(cache_options_ & BufferOpts::USE_HDFS_CACHE, 0);
}

paimon::Status ImpalaPaimonFileSystem::GetConnection(const string& path, hdfsFS* fs) {
  Status status = HdfsFsCache::instance()->GetConnection(path, fs);
  if (!status.ok()) return ToPaimonStatus(status);
  return paimon::Status::OK();
}

paimon::Status ImpalaPaimonFileSystem::GetPathInfo(
    const string& path, PathInfo* info) const {
  {
    std::lock_guard<std::mutex> l(lock_);
    auto it = path_cache_.find(path);
    if (it != path_cache_.end()) {
      *info = it->second;
      return paimon::Status::OK();
    }
  }
  PathInfo result;
  PAIMON_RETURN_NOT_OK(GetConnection(path, &result.fs));
  hdfsFileInfo* file_info = hdfsGetPathInfo(result.fs, path.c_str());
  if (file_info == nullptr) {
    if (errno == ENOENT) return paimon::Status::NotExist("Path not found: ", path);
    return paimon::Status::IOError(GetHdfsErrorMsg("Failed to get file info ", path));
  }
  result.is_dir = file_info->mKind == kObjectKindDirectory;
  result.length = file_info->mSize;
  result.mtime_ms = ToMtimeMs(file_info->mLastMod);
  hdfsFreeFileInfo(file_info, 1);
  // Only files are cached; directories may gain entries while the scan runs.
  if (!result.is_dir) {
    std::lock_guard<std::mutex> l(lock_);
    path_cache_.emplace(path, result);
  }
  *info = result;
  return paimon::Status::OK();
}

paimon::Result<unique_ptr<paimon::InputStream>> ImpalaPaimonFileSystem::Open(
    const string& path) const {
  PathInfo info;
  PAIMON_RETURN_NOT_OK(GetPathInfo(path, &info));
  if (info.is_dir) return paimon::Status::Invalid("Cannot open directory ", path);
  return unique_ptr<paimon::InputStream>(new ImpalaPaimonInputStream(
      reader_context_, path, info.fs, info.length, info.mtime_ms, cache_options_));
}

paimon::Result<unique_ptr<paimon::OutputStream>> ImpalaPaimonFileSystem::Create(
    const string& path, bool overwrite) const {
  return paimon::Status::NotImplemented("Impala Paimon file system is read-only");
}

paimon::Status ImpalaPaimonFileSystem::Mkdirs(const string& path) const {
  return paimon::Status::NotImplemented("Impala Paimon file system is read-only");
}

paimon::Status ImpalaPaimonFileSystem::Rename(
    const string& src, const string& dst) const {
  return paimon::Status::NotImplemented("Impala Paimon file system is read-only");
}

paimon::Status ImpalaPaimonFileSystem::Delete(const string& path, bool recursive) const {
  return paimon::Status::NotImplemented("Impala Paimon file system is read-only");
}

paimon::Result<paimon::FileStatus> ImpalaPaimonFileSystem::GetFileStatus(
    const string& path) const {
  PathInfo info;
  PAIMON_RETURN_NOT_OK(GetPathInfo(path, &info));
  return paimon::FileStatus(path, info.length, info.is_dir, info.mtime_ms);
}

paimon::Status ImpalaPaimonFileSystem::ListDir(const string& directory,
    vector<paimon::BasicFileStatus>* file_status_list) const {
  vector<paimon::FileStatus> statuses;
  PAIMON_RETURN_NOT_OK(ListFileStatus(directory, &statuses));
  for (const auto& status : statuses) {
    file_status_list->emplace_back(status.GetPath(), status.IsDir());
  }
  return paimon::Status::OK();
}

paimon::Status ImpalaPaimonFileSystem::ListFileStatus(const string& path,
    vector<paimon::FileStatus>* file_status_list) const {
  hdfsFS fs;
  PAIMON_RETURN_NOT_OK(GetConnection(path, &fs));
  int num_entries = 0;
  errno = 0;
  hdfsFileInfo* entries = hdfsListDirectory(fs, path.c_str(), &num_entries);
  if (entries == nullptr) {
    // libhdfs returns nullptr with errno 0 for an empty directory.
    if (errno == 0) return paimon::Status::OK();
    if (errno == ENOENT) return paimon::Status::NotExist("Path not found: ", path);
    return paimon::Status::IOError(GetHdfsErrorMsg("Failed to list directory ", path));
  }
  for (int i = 0; i < num_entries; ++i) {
    const hdfsFileInfo& entry = entries[i];
    file_status_list->emplace_back(string(entry.mName), entry.mSize,
        entry.mKind == kObjectKindDirectory, ToMtimeMs(entry.mLastMod));
  }
  hdfsFreeFileInfo(entries, num_entries);
  return paimon::Status::OK();
}

paimon::Result<bool> ImpalaPaimonFileSystem::Exists(const string& path) const {
  PathInfo info;
  paimon::Status status = GetPathInfo(path, &info);
  if (status.ok()) return true;
  if (status.IsNotExist()) return false;
  return status;
}

} // namespace impala

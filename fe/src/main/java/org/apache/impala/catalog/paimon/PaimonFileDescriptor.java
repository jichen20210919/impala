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

package org.apache.impala.catalog.paimon;

import com.google.common.base.Preconditions;

import org.apache.impala.catalog.FileDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;

import java.nio.ByteBuffer;

/**
 * One Paimon data file prepared for a future NATIVE_HDFS scan. The embedded
 * {@link org.apache.impala.fb.FbSplitFileMetadata} carries this file's own
 * format, schema id, row count, optional deletion vector, and identity
 * partition values. Format is not taken from the synthetic partition.
 */
public final class PaimonFileDescriptor {
  private final FileDescriptor fileDesc_;
  private final String canonicalPath_;
  private final HdfsFileFormat fileFormat_;
  private final long schemaId_;
  private final long rowCount_;
  private final ByteBuffer splitFileMetadata_;
  /** Separate {@code FbPaimonDeletionVector}, or null when this file has no DV. */
  private final ByteBuffer deletionVector_;

  PaimonFileDescriptor(FileDescriptor fileDesc, String canonicalPath,
      HdfsFileFormat fileFormat, long schemaId, long rowCount,
      ByteBuffer splitFileMetadata, ByteBuffer deletionVector) {
    fileDesc_ = Preconditions.checkNotNull(fileDesc);
    canonicalPath_ = Preconditions.checkNotNull(canonicalPath);
    fileFormat_ = Preconditions.checkNotNull(fileFormat);
    schemaId_ = schemaId;
    rowCount_ = rowCount;
    splitFileMetadata_ = Preconditions.checkNotNull(splitFileMetadata);
    deletionVector_ = deletionVector;
  }

  public FileDescriptor fileDescriptor() { return fileDesc_; }

  /** Stable absolute path used to associate a data file with its DV. */
  public String canonicalPath() { return canonicalPath_; }

  public HdfsFileFormat fileFormat() { return fileFormat_; }

  public long schemaId() { return schemaId_; }

  public long rowCount() { return rowCount_; }

  /** Encoded {@code FbSplitFileMetadata}. Position is unchanged for the caller. */
  public ByteBuffer splitFileMetadata() { return splitFileMetadata_.duplicate(); }

  /**
   * Encoded {@code FbPaimonDeletionVector}, or null when the planned DV entry
   * for this data file is null.
   */
  public ByteBuffer deletionVector() {
    return deletionVector_ == null ? null : deletionVector_.duplicate();
  }
}

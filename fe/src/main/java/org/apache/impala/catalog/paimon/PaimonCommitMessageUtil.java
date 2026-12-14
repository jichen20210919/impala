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

import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;

import com.google.common.hash.Hashing;

import org.apache.impala.thrift.TPaimonOperationParam;

import java.util.List;

/** Validates Paimon writer commit messages before catalog finalization. */
public final class PaimonCommitMessageUtil {
  private PaimonCommitMessageUtil() {}

  public static String digestCommitMessages(TPaimonOperationParam param) {
    if (param.getCommit_messagesSize() == 0) return "";
    com.google.common.hash.Hasher hasher = Hashing.sha256().newHasher();
    for (java.nio.ByteBuffer buf : param.getCommit_messages()) {
      java.nio.ByteBuffer dup = buf.duplicate();
      byte[] bytes = new byte[dup.remaining()];
      dup.get(bytes);
      hasher.putBytes(bytes);
    }
    return hasher.hash().toString();
  }

  public static void validateOverwriteCommitMessages(List<CommitMessage> messages)
      throws ImpalaRuntimeException {
    for (CommitMessage message : messages) {
      if (!(message instanceof CommitMessageImpl)) continue;
      CommitMessageImpl impl = (CommitMessageImpl) message;
      CompactIncrement compact = impl.compactIncrement();
      if (compact != null && !compact.isEmpty()) {
        throw new ImpalaRuntimeException(String.format(
            "INSERT OVERWRITE must not emit compact increments (partition=%s bucket=%d)",
            impl.partition(), impl.bucket()));
      }
      DataIncrement increment = impl.newFilesIncrement();
      if (increment != null && !increment.deletedFiles().isEmpty()) {
        throw new ImpalaRuntimeException(String.format(
            "INSERT OVERWRITE writer must not delete existing data files in "
                + "newFilesIncrement (partition=%s bucket=%d deleted=%d)",
            impl.partition(), impl.bucket(), increment.deletedFiles().size()));
      }
    }
  }
}
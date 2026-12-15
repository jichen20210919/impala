/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.impala.catalog.paimon;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.thrift.TPaimonOperationParam;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.junit.Test;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** Plan 01 DV03: overwrite commit messages must not carry compact or writer deletions. */
public class PaimonCommitMessageUtilTest {
  @Test
  public void validateEmptyAppendOnlyOverwriteMessages() throws Exception {
    CommitMessageImpl message = new CommitMessageImpl(
        BinaryRow.EMPTY_ROW,
        0,
        null,
        DataIncrement.emptyIncrement(),
        CompactIncrement.emptyIncrement());
    PaimonCommitMessageUtil.validateOverwriteCommitMessages(
        Collections.singletonList(message));
  }

  @Test
  public void digestCommitMessagesIsStable() {
    TPaimonOperationParam param = new TPaimonOperationParam();
    assertEquals("", PaimonCommitMessageUtil.digestCommitMessages(param));
    param.addToCommit_messages(ByteBuffer.wrap(new byte[] {1, 2}));
    param.addToCommit_messages(ByteBuffer.wrap(new byte[] {3}));
    String digest = PaimonCommitMessageUtil.digestCommitMessages(param);
    assertTrue(digest.length() > 10);
    assertEquals(digest, PaimonCommitMessageUtil.digestCommitMessages(param));
  }

  @Test(expected = ImpalaRuntimeException.class)
  public void rejectsCompactIncrements() throws Exception {
    DataFileMeta compactFile = Mockito.mock(DataFileMeta.class);
    CompactIncrement compact = new CompactIncrement(
        Collections.singletonList(compactFile),
        Collections.emptyList(),
        Collections.emptyList());
    CommitMessageImpl message = new CommitMessageImpl(
        BinaryRow.EMPTY_ROW,
        1,
        null,
        DataIncrement.emptyIncrement(),
        compact);
    PaimonCommitMessageUtil.validateOverwriteCommitMessages(
        Collections.singletonList(message));
  }

  @Test(expected = ImpalaRuntimeException.class)
  public void rejectsWriterDeletedFiles() throws Exception {
    DataFileMeta deleted = Mockito.mock(DataFileMeta.class);
    DataIncrement increment = new DataIncrement(
        Collections.emptyList(),
        Collections.singletonList(deleted),
        Collections.emptyList());
    CommitMessageImpl message = new CommitMessageImpl(
        BinaryRow.EMPTY_ROW,
        2,
        null,
        increment,
        CompactIncrement.emptyIncrement());
    PaimonCommitMessageUtil.validateOverwriteCommitMessages(
        Collections.singletonList(message));
  }

  @Test
  public void skipsNonImplCommitMessages() throws Exception {
    CommitMessage other = Mockito.mock(CommitMessage.class);
    List<CommitMessage> messages = Arrays.asList(other,
        new CommitMessageImpl(BinaryRow.EMPTY_ROW, 0, null,
            DataIncrement.emptyIncrement(), CompactIncrement.emptyIncrement()));
    PaimonCommitMessageUtil.validateOverwriteCommitMessages(messages);
  }
}
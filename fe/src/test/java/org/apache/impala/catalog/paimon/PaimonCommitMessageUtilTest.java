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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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

  private static DataFileMeta mockFile(String name, long rows) {
    DataFileMeta file = Mockito.mock(DataFileMeta.class);
    Mockito.when(file.fileName()).thenReturn(name);
    Mockito.when(file.rowCount()).thenReturn(rows);
    Mockito.when(file.assignFileSource(Mockito.any())).thenReturn(file);
    return file;
  }

  private static CommitMessageImpl sinkMessage(int bucket, DataFileMeta... newFiles) {
    return new CommitMessageImpl(BinaryRow.EMPTY_ROW, bucket, 2,
        new DataIncrement(Arrays.asList(newFiles), Collections.emptyList(),
            Collections.emptyList()),
        CompactIncrement.emptyIncrement());
  }

  @Test
  public void convertsSinkMessagesToCompactMessages() throws Exception {
    DataFileMeta old1 = mockFile("old-1", 3);
    DataFileMeta old2 = mockFile("old-2", 3);
    DataFileMeta old3 = mockFile("old-3", 5);
    Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> before = new LinkedHashMap<>();
    before.put(new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0),
        Arrays.asList(old1, old2));
    before.put(new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 1),
        Collections.singletonList(old3));
    DataFileMeta new1 = mockFile("new-1", 2);
    DataFileMeta new2 = mockFile("new-2", 4);
    DataFileMeta new3 = mockFile("new-3", 5);
    // Two writers wrote bucket 0, their messages are merged.
    List<CommitMessage> sink = Arrays.asList(
        sinkMessage(0, new1), sinkMessage(1, new3), sinkMessage(0, new2));

    List<CommitMessage> result = PaimonCommitMessageUtil.toCompactMessages(sink, before);
    assertEquals(2, result.size());
    CommitMessageImpl bucket0 = (CommitMessageImpl) result.get(0);
    assertEquals(0, bucket0.bucket());
    assertTrue(bucket0.newFilesIncrement().isEmpty());
    assertEquals(Arrays.asList(old1, old2), bucket0.compactIncrement().compactBefore());
    assertEquals(Arrays.asList(new1, new2), bucket0.compactIncrement().compactAfter());
    CommitMessageImpl bucket1 = (CommitMessageImpl) result.get(1);
    assertEquals(Collections.singletonList(old3),
        bucket1.compactIncrement().compactBefore());
    assertEquals(Collections.singletonList(new3),
        bucket1.compactIncrement().compactAfter());
  }

  @Test
  public void compactAcceptsLiveRowCountBelowFileRowCount() throws Exception {
    DataFileMeta old1 = mockFile("old-1", 5);
    PaimonCompactionUtil.BucketKey key =
        new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0);
    Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> before = new LinkedHashMap<>();
    before.put(key, Collections.singletonList(old1));
    Map<PaimonCompactionUtil.BucketKey, Long> liveRows = new LinkedHashMap<>();
    // The file holds 5 rows, 3 of which a deletion vector removed.
    liveRows.put(key, 2L);
    DataFileMeta rewritten = mockFile("new-1", 2);
    List<CommitMessage> result = PaimonCommitMessageUtil.toCompactMessages(
        Collections.singletonList(sinkMessage(0, rewritten)), before, liveRows);
    assertEquals(1, result.size());
    CommitMessageImpl message = (CommitMessageImpl) result.get(0);
    assertEquals(Collections.singletonList(old1),
        message.compactIncrement().compactBefore());
    assertEquals(Collections.singletonList(rewritten),
        message.compactIncrement().compactAfter());
  }

  @Test(expected = ImpalaRuntimeException.class)
  public void compactRejectsLiveRowCountMismatch() throws Exception {
    PaimonCompactionUtil.BucketKey key =
        new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0);
    Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> before = new LinkedHashMap<>();
    before.put(key, Collections.singletonList(mockFile("old-1", 5)));
    Map<PaimonCompactionUtil.BucketKey, Long> liveRows = new LinkedHashMap<>();
    liveRows.put(key, 2L);
    PaimonCommitMessageUtil.toCompactMessages(
        Collections.singletonList(sinkMessage(0, mockFile("new-1", 3))), before,
        liveRows);
  }

  @Test(expected = ImpalaRuntimeException.class)
  public void compactRejectsRowCountMismatch() throws Exception {
    Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> before = new LinkedHashMap<>();
    before.put(new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0),
        Collections.singletonList(mockFile("old-1", 3)));
    PaimonCommitMessageUtil.toCompactMessages(
        Collections.singletonList(sinkMessage(0, mockFile("new-1", 2))), before);
  }

  @Test(expected = ImpalaRuntimeException.class)
  public void compactRejectsMissingOutput() throws Exception {
    Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> before = new LinkedHashMap<>();
    before.put(new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0),
        Collections.singletonList(mockFile("old-1", 3)));
    PaimonCommitMessageUtil.toCompactMessages(Collections.emptyList(), before);
  }

  @Test(expected = ImpalaRuntimeException.class)
  public void compactRejectsOutputInUnselectedBucket() throws Exception {
    Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> before = new LinkedHashMap<>();
    before.put(new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0),
        Collections.singletonList(mockFile("old-1", 3)));
    PaimonCommitMessageUtil.toCompactMessages(
        Collections.singletonList(sinkMessage(1, mockFile("new-1", 3))), before);
  }

  @Test(expected = ImpalaRuntimeException.class)
  public void compactRejectsWriterDeletedFiles() throws Exception {
    Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> before = new LinkedHashMap<>();
    before.put(new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0),
        Collections.singletonList(mockFile("old-1", 3)));
    CommitMessageImpl message = new CommitMessageImpl(BinaryRow.EMPTY_ROW, 0, null,
        new DataIncrement(Collections.singletonList(mockFile("new-1", 3)),
            Collections.singletonList(mockFile("old-1", 3)), Collections.emptyList()),
        CompactIncrement.emptyIncrement());
    PaimonCommitMessageUtil.toCompactMessages(
        Collections.singletonList(message), before);
  }

  @Test
  public void skipsNonImplCommitMessages() throws Exception {
    CommitMessage other = Mockito.mock(CommitMessage.class);
    List<CommitMessage> messages = Arrays.asList(other,
        new CommitMessageImpl(BinaryRow.EMPTY_ROW, 0, null,
            DataIncrement.emptyIncrement(), CompactIncrement.emptyIncrement()));
    PaimonCommitMessageUtil.validateOverwriteCommitMessages(messages);
  }

  /** A message of a primary-key full compaction of one bucket. */
  private static CommitMessageImpl pkCompactMessage(int bucket,
      List<DataFileMeta> before, List<DataFileMeta> after) {
    return new CommitMessageImpl(BinaryRow.EMPTY_ROW, bucket, 2,
        DataIncrement.emptyIncrement(),
        new CompactIncrement(before, after, Collections.emptyList()));
  }

  @Test
  public void validatePrimaryKeyCompactMessagesKeepsMessages() throws Exception {
    DataFileMeta old1 = mockFile("old-1", 3);
    DataFileMeta old2 = mockFile("old-2", 3);
    DataFileMeta new1 = mockFile("new-1", 4);
    PaimonCompactionUtil.BucketKey bucket0 =
        new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0);
    // A row count that the merge engine changed is not an error for a primary key.
    CommitMessageImpl message = pkCompactMessage(0, Arrays.asList(old1, old2),
        Collections.singletonList(new1));
    List<CommitMessage> result = PaimonCommitMessageUtil.validatePrimaryKeyCompactMessages(
        Collections.singletonList(message), Collections.singleton(bucket0),
        new java.util.HashSet<>(Arrays.asList("old-1", "old-2")));
    assertEquals(Collections.singletonList(message), result);
  }

  @Test
  public void validatePrimaryKeyCompactMessagesAcceptsEmptyMessage() throws Exception {
    // A bucket with nothing to merge gives a message without compact increments.
    PaimonCompactionUtil.BucketKey bucket0 =
        new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0);
    CommitMessageImpl message = new CommitMessageImpl(BinaryRow.EMPTY_ROW, 0, 2,
        DataIncrement.emptyIncrement(), CompactIncrement.emptyIncrement());
    assertEquals(1, PaimonCommitMessageUtil.validatePrimaryKeyCompactMessages(
        Collections.singletonList(message), Collections.singleton(bucket0),
        Collections.emptySet()).size());
  }

  @Test(expected = ImpalaRuntimeException.class)
  public void validatePrimaryKeyCompactMessagesRejectsUnselectedBucket() throws Exception {
    PaimonCompactionUtil.BucketKey bucket0 =
        new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0);
    PaimonCommitMessageUtil.validatePrimaryKeyCompactMessages(
        Collections.singletonList(pkCompactMessage(1,
            Collections.singletonList(mockFile("old-1", 3)), Collections.emptyList())),
        Collections.singleton(bucket0), Collections.singleton("old-1"));
  }

  @Test(expected = ImpalaRuntimeException.class)
  public void validatePrimaryKeyCompactMessagesRejectsUnselectedFile() throws Exception {
    PaimonCompactionUtil.BucketKey bucket0 =
        new PaimonCompactionUtil.BucketKey(BinaryRow.EMPTY_ROW, 0);
    PaimonCommitMessageUtil.validatePrimaryKeyCompactMessages(
        Collections.singletonList(pkCompactMessage(0,
            Arrays.asList(mockFile("old-1", 3), mockFile("other", 3)),
            Collections.emptyList())),
        Collections.singleton(bucket0), Collections.singleton("old-1"));
  }
}
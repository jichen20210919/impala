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

package org.apache.impala.util.paimon;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.Bitmap64DeletionVector;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.TableRead;

/**
 * Test-only helper that marks rows of an append-only Paimon table deleted by writing
 * deletion vectors. Impala DELETE requires a primary key, so tests that compact append
 * tables with deletion vectors cannot create the vectors through Impala.
 *
 * <p>Usage: {@code PaimonSdkAppendDeleteMain <table-path> <id>[,<id>...]}
 * The table must have an INT column named {@code id}. Each id is deleted in every file
 * that contains it. Positions are the row positions in the data file.
 */
public final class PaimonSdkAppendDeleteMain {
  private PaimonSdkAppendDeleteMain() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 2 || args[0].isEmpty() || args[1].isEmpty()) {
      System.err.println(
          "Usage: PaimonSdkAppendDeleteMain <table-path> <id>[,<id>...]");
      System.exit(2);
    }
    Set<Integer> ids = new HashSet<>();
    for (String part : args[1].split(",")) {
      ids.add(Integer.valueOf(part.trim()));
    }
    Options options = new Options();
    options.set(CoreOptions.PATH, args[0]);
    CatalogContext context = CatalogContext.create(options, new Configuration());
    FileStoreTable table = FileStoreTableFactory.create(context);
    int idIndex = table.rowType().getFieldIndex("id");
    if (idIndex < 0) {
      System.err.println("Table has no INT column named id: " + args[0]);
      System.exit(2);
    }
    if (!table.latestSnapshot().isPresent()) {
      System.err.println("Table has no snapshot: " + args[0]);
      System.exit(1);
    }
    Snapshot snapshot = table.latestSnapshot().get();
    boolean bitmap64 = table.coreOptions().deletionVectorBitmap64();
    boolean fixed = table.bucketMode() == BucketMode.HASH_FIXED;
    IndexFileHandler handler = table.store().newIndexFileHandler();
    Map<BucketKey, BaseAppendDeleteFileMaintainer> maintainers = new HashMap<>();
    TableRead read = table.newReadBuilder().newRead();
    long marked = 0;
    for (DataSplit split : table.newSnapshotReader().withSnapshot(snapshot)
        .read().dataSplits()) {
      for (DataFileMeta file : split.dataFiles()) {
        DeletionVector vector = bitmap64
            ? new Bitmap64DeletionVector() : new BitmapDeletionVector();
        DataSplit oneFile = DataSplit.builder()
            .withSnapshot(split.snapshotId())
            .withPartition(split.partition())
            .withBucket(split.bucket())
            .withBucketPath(split.bucketPath())
            .withTotalBuckets(split.totalBuckets())
            .withDataFiles(Collections.singletonList(file))
            .isStreaming(false)
            .rawConvertible(split.rawConvertible())
            .build();
        long[] position = new long[] {0};
        try (RecordReader<InternalRow> reader = read.createReader(oneFile)) {
          reader.forEachRemaining(row -> {
            if (!row.isNullAt(idIndex) && ids.contains(row.getInt(idIndex))) {
              vector.delete(position[0]);
            }
            position[0]++;
          });
        }
        if (vector.isEmpty()) continue;
        marked += vector.getCardinality();
        BucketKey key = new BucketKey(split.partition(), split.bucket(),
            split.totalBuckets());
        BaseAppendDeleteFileMaintainer maintainer = maintainers.get(key);
        if (maintainer == null) {
          maintainer = fixed
              ? BaseAppendDeleteFileMaintainer.forBucketedAppend(
                  handler, snapshot, key.partition, key.bucket)
              : BaseAppendDeleteFileMaintainer.forUnawareAppend(
                  handler, snapshot, key.partition);
          maintainers.put(key, maintainer);
        }
        maintainer.notifyNewDeletionVector(file.fileName(), vector);
      }
    }
    if (marked == 0) {
      System.err.println("None of the ids were found: " + ids);
      System.exit(1);
    }
    List<CommitMessage> messages = new ArrayList<>();
    for (Map.Entry<BucketKey, BaseAppendDeleteFileMaintainer> entry
        : maintainers.entrySet()) {
      List<IndexFileMeta> added = new ArrayList<>();
      List<IndexFileMeta> deleted = new ArrayList<>();
      for (IndexManifestEntry indexEntry : entry.getValue().persist()) {
        if (indexEntry.kind() == FileKind.ADD) {
          added.add(indexEntry.indexFile());
        } else {
          deleted.add(indexEntry.indexFile());
        }
      }
      if (added.isEmpty() && deleted.isEmpty()) continue;
      BucketKey key = entry.getKey();
      messages.add(new CommitMessageImpl(key.partition, key.bucket, key.totalBuckets,
          new DataIncrement(Collections.emptyList(), Collections.emptyList(),
              Collections.emptyList(), added, deleted),
          CompactIncrement.emptyIncrement()));
    }
    TableCommitImpl commit = table.newCommit("impala-optimize-dv");
    try {
      commit.commit(messages);
    } finally {
      commit.close();
    }
    System.out.println("marked " + marked + " row(s) in " + messages.size()
        + " bucket(s)");
  }

  /** The (partition, bucket) a deletion-vector maintainer belongs to. */
  private static final class BucketKey {
    private final BinaryRow partition;
    private final int bucket;
    private final Integer totalBuckets;

    private BucketKey(BinaryRow partition, int bucket, Integer totalBuckets) {
      this.partition = partition.copy();
      this.bucket = bucket;
      this.totalBuckets = totalBuckets;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof BucketKey)) return false;
      BucketKey that = (BucketKey) other;
      return bucket == that.bucket && partition.equals(that.partition);
    }

    @Override
    public int hashCode() {
      return 31 * partition.hashCode() + bucket;
    }
  }
}

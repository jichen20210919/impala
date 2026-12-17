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
import org.apache.paimon.Snapshot;
import org.apache.paimon.deletionvectors.BucketedDvMaintainer;
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile;
import org.apache.paimon.deletionvectors.append.AppendDeleteFileMaintainer;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.utils.Filter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.hash.Hashing;

import org.apache.impala.thrift.TPaimonOperationParam;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import javax.annotation.Nullable;

/** Validates Paimon writer commit messages before catalog finalization. */
public final class PaimonCommitMessageUtil {
  private static final Logger LOG =
      LoggerFactory.getLogger(PaimonCommitMessageUtil.class);

  private PaimonCommitMessageUtil() {}

  /** A deletion-vector index file written before the snapshot commit. */
  private static final class WrittenIndex {
    private final PaimonCompactionUtil.BucketKey key_;
    private final IndexFileMeta meta_;

    private WrittenIndex(PaimonCompactionUtil.BucketKey key, IndexFileMeta meta) {
      key_ = key;
      meta_ = meta;
    }
  }

  /** Index files a compact commit adds and drops for one bucket. */
  private static final class IndexRewrite {
    private final List<IndexFileMeta> added_ = new ArrayList<>();
    private final List<IndexFileMeta> deleted_ = new ArrayList<>();
  }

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

  /**
   * Checks the commit messages of a primary-key OPTIMIZE TABLE statement. Each task ran
   * Paimon's full compaction of one bucket, so its message already holds the compact
   * increment of that bucket: the files it compacted (compactBefore) and the files it
   * wrote (compactAfter, changelog, index files). Such messages are committed as they
   * are. Each message must name a selected bucket and compact only files in
   * 'filesToReplace'. No row count is checked, because the merge engine drops duplicate
   * and deleted rows. A commit whose compacted files a concurrent commit removed is
   * rejected by Paimon's conflict check.
   *
   * @param selectedBuckets the buckets the statement selected, which still have files.
   * @param filesToReplace the names of the files of those buckets that the statement
   *     read.
   */
  public static List<CommitMessage> validatePrimaryKeyCompactMessages(
      List<CommitMessage> sinkMessages,
      Set<PaimonCompactionUtil.BucketKey> selectedBuckets,
      Set<String> filesToReplace) throws ImpalaRuntimeException {
    for (CommitMessage message : sinkMessages) {
      if (!(message instanceof CommitMessageImpl)) {
        throw new ImpalaRuntimeException("Unexpected Paimon commit message type "
            + message.getClass().getName());
      }
      CommitMessageImpl impl = (CommitMessageImpl) message;
      String where = String.format("(partition=%s bucket=%d)", impl.partition(),
          impl.bucket());
      PaimonCompactionUtil.BucketKey key =
          new PaimonCompactionUtil.BucketKey(impl.partition(), impl.bucket());
      if (!selectedBuckets.contains(key)) {
        throw new ImpalaRuntimeException(
            "OPTIMIZE writer compacted a bucket that was not selected " + where);
      }
      CompactIncrement compact = impl.compactIncrement();
      if (compact == null) continue;
      for (DataFileMeta file : compact.compactBefore()) {
        if (!filesToReplace.contains(file.fileName())) {
          throw new ImpalaRuntimeException(String.format(
              "OPTIMIZE writer compacted file %s that was not selected %s",
              file.fileName(), where));
        }
      }
    }
    return sinkMessages;
  }

  /**
   * Converts the commit messages of the table sinks of an OPTIMIZE TABLE statement,
   * which only add new files, into messages that replace 'filesToReplace' with the new
   * files in a COMPACT snapshot. The new files must be in the same (partition, bucket)
   * and hold as many live rows as the files they replace. 'liveRows', when set, is that
   * count per bucket (row count minus deletion-vector cardinality). Otherwise the full
   * file row count is used. Messages of the same (partition, bucket) are merged into one.
   */
  public static List<CommitMessage> toCompactMessages(List<CommitMessage> sinkMessages,
      Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> filesToReplace)
      throws ImpalaRuntimeException {
    return toCompactMessages(sinkMessages, filesToReplace, null);
  }

  /**
   * Same as {@link #toCompactMessages(List, Map)}, checking each bucket against
   * 'liveRows' instead of the files' full row counts.
   */
  public static List<CommitMessage> toCompactMessages(List<CommitMessage> sinkMessages,
      Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> filesToReplace,
      @Nullable Map<PaimonCompactionUtil.BucketKey, Long> liveRows)
      throws ImpalaRuntimeException {
    return toCompactMessages(null, null, sinkMessages, filesToReplace, liveRows, null,
        false, false);
  }

  /**
   * Same as {@link #toCompactMessages(List, Map)}, and drops the deletion-vector indexes
   * of the compacted files. 'planned' is the result of re-planning those files on
   * 'snapshot'. A bucket that also has an index of another type fails, because that
   * index would keep pointing at the removed files.
   */
  public static List<CommitMessage> toCompactMessages(FileStoreTable table,
      Snapshot snapshot, List<CommitMessage> sinkMessages,
      PaimonCompactionUtil.PlannedFiles planned) throws ImpalaRuntimeException {
    return toCompactMessages(table, snapshot, sinkMessages, planned, false, false);
  }

  /**
   * Same as {@link #toCompactMessages(FileStoreTable, Snapshot, List,
   * PaimonCompactionUtil.PlannedFiles)}. With 'rewriteRows' the new files of a bucket may
   * hold fewer rows than the files they replace, as the rows are removed by a
   * copy-on-write DELETE, but not more. With 'rowsMayIncrease' they may also hold more
   * rows, as a copy-on-write MERGE writes the source rows that are not matched. The row
   * count is then not checked, and the commit still fails if a replaced file is gone.
   */
  public static List<CommitMessage> toCompactMessages(FileStoreTable table,
      Snapshot snapshot, List<CommitMessage> sinkMessages,
      PaimonCompactionUtil.PlannedFiles planned, boolean rewriteRows,
      boolean rowsMayIncrease) throws ImpalaRuntimeException {
    return toCompactMessages(table, snapshot, sinkMessages, planned.getFiles(),
        null, planned, rewriteRows, rowsMayIncrease);
  }

  private static List<CommitMessage> toCompactMessages(@Nullable FileStoreTable table,
      @Nullable Snapshot snapshot, List<CommitMessage> sinkMessages,
      Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> filesToReplace,
      @Nullable Map<PaimonCompactionUtil.BucketKey, Long> liveRows,
      @Nullable PaimonCompactionUtil.PlannedFiles planned, boolean rewriteRows,
      boolean rowsMayIncrease) throws ImpalaRuntimeException {
    Map<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> added = new LinkedHashMap<>();
    Map<PaimonCompactionUtil.BucketKey, Integer> totalBuckets = new HashMap<>();
    for (CommitMessage message : sinkMessages) {
      if (!(message instanceof CommitMessageImpl)) {
        throw new ImpalaRuntimeException("Unexpected Paimon commit message type "
            + message.getClass().getName());
      }
      CommitMessageImpl impl = (CommitMessageImpl) message;
      String where = String.format("(partition=%s bucket=%d)", impl.partition(),
          impl.bucket());
      CompactIncrement compact = impl.compactIncrement();
      if (compact != null && !compact.isEmpty()) {
        throw new ImpalaRuntimeException(
            "OPTIMIZE writer must not emit compact increments " + where);
      }
      DataIncrement increment = impl.newFilesIncrement();
      if (increment == null || increment.newFiles().isEmpty()) continue;
      if (!increment.deletedFiles().isEmpty() || !increment.changelogFiles().isEmpty()
          || !increment.newIndexFiles().isEmpty()
          || !increment.deletedIndexFiles().isEmpty()) {
        throw new ImpalaRuntimeException(
            "OPTIMIZE writer must only add data files " + where);
      }
      PaimonCompactionUtil.BucketKey key =
          new PaimonCompactionUtil.BucketKey(impl.partition(), impl.bucket());
      if (!filesToReplace.containsKey(key)) {
        throw new ImpalaRuntimeException(String.format(
            "OPTIMIZE wrote files to %s, which holds none of the selected files. The "
                + "table may have been modified concurrently.", where));
      }
      added.computeIfAbsent(key, k -> new ArrayList<>())
          .addAll(increment.newFiles());
      totalBuckets.putIfAbsent(key, impl.totalBuckets());
    }

    // Check every bucket before writing any index file, so a row-count failure leaves
    // nothing to clean up.
    for (Map.Entry<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> entry :
        filesToReplace.entrySet()) {
      List<DataFileMeta> before = entry.getValue();
      if (before.isEmpty()) continue;
      List<DataFileMeta> after = added.getOrDefault(entry.getKey(), new ArrayList<>());
      long rowsBefore = expectedLiveRows(entry.getKey(), before, liveRows, planned);
      long rowsAfter = 0;
      for (DataFileMeta file : after) rowsAfter += file.rowCount();
      boolean rowCountMismatch = rewriteRows
          ? !rowsMayIncrease && rowsAfter > rowsBefore
          : rowsBefore != rowsAfter;
      if (rowCountMismatch) {
        throw new ImpalaRuntimeException(String.format(
            "OPTIMIZE rewrote %d row(s) instead of %d in %s. The table may have been "
                + "modified concurrently.", rowsAfter, rowsBefore, entry.getKey()));
      }
    }
    if (table != null && snapshot != null) {
      for (Map.Entry<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> entry :
          filesToReplace.entrySet()) {
        if (entry.getValue().isEmpty()) continue;
        rejectOtherIndexes(table, snapshot, entry.getKey());
      }
    }

    List<CommitMessage> result = new ArrayList<>();
    List<WrittenIndex> written = new ArrayList<>();
    try {
      for (Map.Entry<PaimonCompactionUtil.BucketKey, List<DataFileMeta>> entry :
          filesToReplace.entrySet()) {
        PaimonCompactionUtil.BucketKey key = entry.getKey();
        List<DataFileMeta> before = entry.getValue();
        if (before.isEmpty()) continue;
        List<DataFileMeta> after = added.getOrDefault(key, new ArrayList<>());
        IndexRewrite rewrite = new IndexRewrite();
        if (table != null && snapshot != null && planned != null
            && bucketHasDeletionVector(planned, before)) {
          rewrite = dropDeletionVectors(table, snapshot, key, before, planned, written);
        }
        List<DataFileMeta> compacted = new ArrayList<>();
        for (DataFileMeta file : after) {
          compacted.add(file.assignFileSource(FileSource.COMPACT));
        }
        result.add(new CommitMessageImpl(key.getPartition(), key.getBucket(),
            totalBuckets(table, key, totalBuckets), DataIncrement.emptyIncrement(),
            new CompactIncrement(new ArrayList<>(before), compacted,
                Collections.emptyList(), rewrite.added_, rewrite.deleted_)));
      }
      return result;
    } catch (ImpalaRuntimeException e) {
      deleteWrittenIndexFiles(table, written);
      throw e;
    } catch (RuntimeException e) {
      deleteWrittenIndexFiles(table, written);
      throw e;
    }
  }

  /**
   * Bucket count of the compact message. The sink supplies it when it wrote files.
   * A bucket whose live rows are all deleted has no sink message; a fixed-bucket table
   * still needs its configured bucket count, and an unaware table leaves it unset.
   */
  @Nullable
  private static Integer totalBuckets(@Nullable FileStoreTable table,
      PaimonCompactionUtil.BucketKey key,
      Map<PaimonCompactionUtil.BucketKey, Integer> fromSink) {
    Integer buckets = fromSink.get(key);
    if (buckets == null && table != null
        && table.bucketMode() == BucketMode.HASH_FIXED) {
      buckets = table.coreOptions().bucket();
    }
    return buckets;
  }

  private static long expectedLiveRows(PaimonCompactionUtil.BucketKey key,
      List<DataFileMeta> before,
      @Nullable Map<PaimonCompactionUtil.BucketKey, Long> liveRows,
      @Nullable PaimonCompactionUtil.PlannedFiles planned) {
    if (planned != null && planned.hasLiveRows(key)) return planned.liveRows(key);
    if (liveRows != null && liveRows.containsKey(key)) return liveRows.get(key);
    long rows = 0;
    for (DataFileMeta file : before) rows += file.rowCount();
    return rows;
  }

  private static boolean bucketHasDeletionVector(
      PaimonCompactionUtil.PlannedFiles planned, List<DataFileMeta> files) {
    for (DataFileMeta file : files) {
      if (planned.hasDeletionVector(file.fileName())) return true;
    }
    return false;
  }

  /**
   * Fails when the bucket has an index that is not a deletion vector. Compaction
   * removes the data files that index describes, and OPTIMIZE does not rewrite it.
   */
  private static void rejectOtherIndexes(FileStoreTable table, Snapshot snapshot,
      PaimonCompactionUtil.BucketKey key) throws ImpalaRuntimeException {
    IndexFileHandler handler = table.store().newIndexFileHandler();
    List<IndexManifestEntry> entries = handler.scan(snapshot,
        (Filter<IndexManifestEntry>) entry ->
            key.getPartition().equals(entry.partition())
                && entry.bucket() == key.getBucket());
    for (IndexManifestEntry entry : entries) {
      String type = entry.indexFile().indexType();
      if (DeletionVectorsIndexFile.DELETION_VECTORS_INDEX.equals(type)) continue;
      throw new ImpalaRuntimeException(String.format(
          "Cannot OPTIMIZE Paimon table %s: %s has an index of type %s. OPTIMIZE only "
              + "updates deletion-vector indexes, so this index would keep pointing at "
              + "the removed files.",
          table.name(), key, type));
    }
  }

  /**
   * Removes the deletion vectors of the compacted files and writes the index that
   * remains for the files that stay. The new index files are recorded in 'written' so
   * they can be deleted if a later bucket fails. Fixed-bucket tables have no
   * notifyRemovedDeletionVector; their vectors are removed through BucketedDvMaintainer,
   * which is what Paimon's own bucketed compaction uses.
   */
  private static IndexRewrite dropDeletionVectors(FileStoreTable table, Snapshot snapshot,
      PaimonCompactionUtil.BucketKey key, List<DataFileMeta> before,
      PaimonCompactionUtil.PlannedFiles planned, List<WrittenIndex> written)
      throws ImpalaRuntimeException {
    IndexFileHandler handler = table.store().newIndexFileHandler();
    IndexRewrite rewrite = new IndexRewrite();
    try {
      if (table.bucketMode() == BucketMode.HASH_FIXED) {
        dropFixedBucketDeletionVectors(
            handler, snapshot, key, before, planned, rewrite, written);
      } else {
        dropUnawareDeletionVectors(
            handler, snapshot, key, before, planned, rewrite, written);
      }
    } catch (ImpalaRuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new ImpalaRuntimeException(String.format(
          "Failed to drop deletion vectors of Paimon table %s in %s: %s",
          table.name(), key, e.getMessage()), e);
    }
    return rewrite;
  }

  private static void dropFixedBucketDeletionVectors(IndexFileHandler handler,
      Snapshot snapshot, PaimonCompactionUtil.BucketKey key, List<DataFileMeta> before,
      PaimonCompactionUtil.PlannedFiles planned, IndexRewrite rewrite,
      List<WrittenIndex> written) throws ImpalaRuntimeException {
    List<IndexFileMeta> existing = handler.scan(snapshot,
        DeletionVectorsIndexFile.DELETION_VECTORS_INDEX, key.getPartition(),
        key.getBucket());
    BucketedDvMaintainer maintainer = BucketedDvMaintainer.factory(handler)
        .create(key.getPartition(), key.getBucket(), existing);
    for (DataFileMeta file : before) {
      if (!planned.hasDeletionVector(file.fileName())) continue;
      if (!maintainer.deletionVectorOf(file.fileName()).isPresent()) {
        throw new ImpalaRuntimeException(String.format(
            "Deletion vector of file %s is not in %s anymore. The table may have been "
                + "modified concurrently.", file.fileName(), key));
      }
      maintainer.removeDeletionVectorOf(file.fileName());
    }
    // No vector remains for this bucket, so the commit only drops the old index.
    if (maintainer.deletionVectors().isEmpty()) {
      rewrite.deleted_.addAll(existing);
      return;
    }
    Optional<IndexFileMeta> rewritten = maintainer.writeDeletionVectorsIndex();
    if (rewritten.isPresent()) {
      rewrite.added_.add(rewritten.get());
      written.add(new WrittenIndex(key, rewritten.get()));
    }
    rewrite.deleted_.addAll(existing);
  }

  private static void dropUnawareDeletionVectors(IndexFileHandler handler,
      Snapshot snapshot, PaimonCompactionUtil.BucketKey key, List<DataFileMeta> before,
      PaimonCompactionUtil.PlannedFiles planned, IndexRewrite rewrite,
      List<WrittenIndex> written) throws ImpalaRuntimeException {
    AppendDeleteFileMaintainer maintainer =
        BaseAppendDeleteFileMaintainer.forUnawareAppend(
            handler, snapshot, key.getPartition());
    for (DataFileMeta file : before) {
      if (!planned.hasDeletionVector(file.fileName())) continue;
      if (maintainer.notifyRemovedDeletionVector(file.fileName()) == null) {
        throw new ImpalaRuntimeException(String.format(
            "Deletion vector of file %s is not in %s anymore. The table may have been "
                + "modified concurrently.", file.fileName(), key));
      }
    }
    for (IndexManifestEntry entry : maintainer.persist()) {
      if (entry.kind() == FileKind.ADD) {
        rewrite.added_.add(entry.indexFile());
        written.add(new WrittenIndex(key, entry.indexFile()));
      } else {
        rewrite.deleted_.add(entry.indexFile());
      }
    }
  }

  /** Deletes index files written for a compact commit that will not be published. */
  private static void deleteWrittenIndexFiles(@Nullable FileStoreTable table,
      List<WrittenIndex> written) {
    if (table == null || written.isEmpty()) return;
    IndexFileHandler handler;
    try {
      handler = table.store().newIndexFileHandler();
    } catch (Exception e) {
      LOG.warn("Failed to open the index handler of Paimon table {} to delete {} "
          + "uncommitted deletion-vector index file(s)", table.name(), written.size(), e);
      return;
    }
    for (WrittenIndex writtenIndex : written) {
      try {
        handler.dvIndex(writtenIndex.key_.getPartition(), writtenIndex.key_.getBucket())
            .delete(writtenIndex.meta_);
      } catch (Exception e) {
        LOG.warn("Failed to delete uncommitted deletion-vector index {} of Paimon "
            + "table {}", writtenIndex.meta_.fileName(), table.name(), e);
      }
    }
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
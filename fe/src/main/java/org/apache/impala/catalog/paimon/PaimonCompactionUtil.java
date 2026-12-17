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
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.utils.InternalRowPartitionComputer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import javax.annotation.Nullable;

/**
 * File selection helpers of OPTIMIZE TABLE for append-only Paimon tables. The selection
 * is made by the coordinator frontend during analysis; catalogd re-plans the same files
 * by name when it commits the rewritten files as a COMPACT snapshot.
 */
public final class PaimonCompactionUtil {
  private PaimonCompactionUtil() {}

  /** Identifies the Paimon bucket directory of a partition. */
  public static final class BucketKey {
    private final BinaryRow partition_;
    private final int bucket_;

    public BucketKey(BinaryRow partition, int bucket) {
      partition_ = partition.copy();
      bucket_ = bucket;
    }

    public BinaryRow getPartition() { return partition_; }
    public int getBucket() { return bucket_; }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof BucketKey)) return false;
      BucketKey other = (BucketKey) o;
      return bucket_ == other.bucket_ && partition_.equals(other.partition_);
    }

    @Override
    public int hashCode() { return 31 * partition_.hashCode() + bucket_; }

    @Override
    public String toString() {
      return "(partition=" + partition_ + ", bucket=" + bucket_ + ")";
    }
  }

  /** The files an OPTIMIZE TABLE statement rewrites. */
  public static final class Selection {
    private final long snapshotId_;
    private final Set<String> fileNames_ = new LinkedHashSet<>();
    private final Set<BucketKey> buckets_ = new LinkedHashSet<>();
    private long totalBytes_ = 0;

    Selection(long snapshotId) { snapshotId_ = snapshotId; }

    public long getSnapshotId() { return snapshotId_; }
    public Set<String> getFileNames() { return fileNames_; }
    public int getNumFiles() { return fileNames_.size(); }
    public int getNumBuckets() { return buckets_.size(); }
    public Set<BucketKey> getBuckets() { return buckets_; }
    public long getTotalBytes() { return totalBytes_; }
    public boolean isEmpty() { return fileNames_.isEmpty(); }
  }

  /**
   * The data files of one snapshot, grouped by (partition, bucket), with the number of
   * rows that remain after deletion vectors. A file with a deletion vector is named in
   * {@link #deletionVectorFiles()}.
   */
  public static final class PlannedFiles {
    private final Snapshot snapshot_;
    private final Map<BucketKey, List<DataFileMeta>> files_;
    private final Map<BucketKey, Long> liveRows_;
    private final Set<String> deletionVectorFiles_;

    private PlannedFiles(Snapshot snapshot, Map<BucketKey, List<DataFileMeta>> files,
        Map<BucketKey, Long> liveRows, Set<String> deletionVectorFiles) {
      snapshot_ = snapshot;
      files_ = files;
      liveRows_ = liveRows;
      deletionVectorFiles_ = deletionVectorFiles;
    }

    static PlannedFiles empty() {
      return new PlannedFiles(null, Collections.emptyMap(), Collections.emptyMap(),
          Collections.emptySet());
    }

    public Snapshot getSnapshot() { return snapshot_; }
    public Map<BucketKey, List<DataFileMeta>> getFiles() { return files_; }
    public long liveRows(BucketKey key) { return liveRows_.getOrDefault(key, 0L); }
    public boolean hasLiveRows(BucketKey key) { return liveRows_.containsKey(key); }

    public boolean hasDeletionVector(String fileName) {
      return deletionVectorFiles_.contains(fileName);
    }
  }

  /**
   * Groups the data files of the latest snapshot by (partition, bucket). 'partitions'
   * restricts the files to the given partition specs (null for the whole table) and
   * 'fileNames' to the given file names (null for all files). Returns an empty result
   * if the table has no snapshot. A deletion vector reduces the live row count of its
   * data file by the vector's cardinality. A vector without a cardinality fails the
   * plan, because the row check could not tell a concurrent delete from a wrong rewrite.
   */
  public static PlannedFiles planFiles(FileStoreTable table,
      @Nullable List<Map<String, String>> partitions, @Nullable Set<String> fileNames)
      throws ImpalaRuntimeException {
    return planFiles(table, partitions, fileNames, null);
  }

  /**
   * Same as {@link #planFiles(FileStoreTable, List, Set)}. 'filter' drops the files that
   * cannot hold a row that satisfies it, using the partition values and file statistics.
   */
  public static PlannedFiles planFiles(FileStoreTable table,
      @Nullable List<Map<String, String>> partitions, @Nullable Set<String> fileNames,
      @Nullable Predicate filter) throws ImpalaRuntimeException {
    Map<BucketKey, List<DataFileMeta>> files = new LinkedHashMap<>();
    Map<BucketKey, Long> liveRows = new LinkedHashMap<>();
    Set<String> deletionVectorFiles = new LinkedHashSet<>();
    try {
      Optional<Snapshot> latest = table.latestSnapshot();
      if (!latest.isPresent()) return PlannedFiles.empty();
      SnapshotReader reader = table.newSnapshotReader().withSnapshot(latest.get());
      if (partitions != null) reader = reader.withPartitionsFilter(partitions);
      if (fileNames != null) reader = reader.withDataFileNameFilter(fileNames::contains);
      if (filter != null) reader = reader.withFilter(filter);
      for (DataSplit split : reader.read().dataSplits()) {
        BucketKey key = new BucketKey(split.partition(), split.bucket());
        List<DeletionFile> deletionFiles =
            split.deletionFiles().orElse(Collections.emptyList());
        List<DataFileMeta> bucketFiles =
            files.computeIfAbsent(key, k -> new ArrayList<>());
        List<DataFileMeta> dataFiles = split.dataFiles();
        for (int i = 0; i < dataFiles.size(); i++) {
          DataFileMeta file = dataFiles.get(i);
          if (fileNames != null && !fileNames.contains(file.fileName())) continue;
          DeletionFile deletion =
              i < deletionFiles.size() ? deletionFiles.get(i) : null;
          long deleted = 0;
          if (deletion != null) {
            if (deletion.cardinality() == null) {
              throw new ImpalaRuntimeException(String.format(
                  "Paimon table %s has a deletion vector for file %s without a "
                      + "cardinality, which OPTIMIZE cannot check.",
                  table.name(), file.fileName()));
            }
            deleted = deletion.cardinality();
            deletionVectorFiles.add(file.fileName());
          }
          long live = file.rowCount() - deleted;
          if (live < 0) {
            throw new ImpalaRuntimeException(String.format(
                "Paimon table %s file %s reports %d deleted row(s), which is more than "
                    + "its %d row(s).",
                table.name(), file.fileName(), deleted, file.rowCount()));
          }
          bucketFiles.add(file);
          liveRows.merge(key, live, Long::sum);
        }
      }
      return new PlannedFiles(latest.get(), files, liveRows, deletionVectorFiles);
    } catch (ImpalaRuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new ImpalaRuntimeException(String.format(
          "Failed to plan the files of Paimon table %s: %s", table.name(),
          e.getMessage()), e);
    }
  }

  /**
   * Selects the files that a copy-on-write UPDATE or DELETE of an append-only table
   * rewrites: the files that can hold a row that satisfies 'filter' (all files if null).
   */
  public static Selection selectFilesToRewrite(FileStoreTable table,
      @Nullable Predicate filter) throws ImpalaRuntimeException {
    Optional<org.apache.paimon.Snapshot> latest = table.latestSnapshot();
    Selection selection = new Selection(latest.isPresent() ? latest.get().id() : -1);
    if (!latest.isPresent()) return selection;
    Map<BucketKey, List<DataFileMeta>> files =
        planFiles(table, null, null, filter).getFiles();
    for (Map.Entry<BucketKey, List<DataFileMeta>> entry : files.entrySet()) {
      if (entry.getValue().isEmpty()) continue;
      selection.buckets_.add(entry.getKey());
      for (DataFileMeta file : entry.getValue()) {
        selection.fileNames_.add(file.fileName());
        selection.totalBytes_ += file.fileSize();
      }
    }
    return selection;
  }

  /**
   * Selects the files OPTIMIZE rewrites. With 'selectAll' (sort compaction) every file
   * of the scope is selected. Otherwise a file is selected if it is smaller than
   * 'thresholdBytes' (the 'target-file-size' option if negative), and only buckets that
   * have at least two such files are selected, as rewriting one file is pointless.
   */
  public static Selection selectFiles(FileStoreTable table,
      @Nullable List<Map<String, String>> partitions, long thresholdBytes,
      boolean selectAll) throws ImpalaRuntimeException {
    Optional<org.apache.paimon.Snapshot> latest = table.latestSnapshot();
    Selection selection = new Selection(latest.isPresent() ? latest.get().id() : -1);
    if (!latest.isPresent()) return selection;
    CoreOptions options = table.coreOptions();
    long threshold = thresholdBytes >= 0 ? thresholdBytes : options.targetFileSize(false);
    Map<BucketKey, List<DataFileMeta>> files =
        planFiles(table, partitions, null).getFiles();
    for (Map.Entry<BucketKey, List<DataFileMeta>> entry : files.entrySet()) {
      List<DataFileMeta> candidates = new ArrayList<>();
      for (DataFileMeta file : entry.getValue()) {
        if (selectAll || file.fileSize() < threshold) candidates.add(file);
      }
      if (candidates.isEmpty() || (!selectAll && candidates.size() < 2)) continue;
      selection.buckets_.add(entry.getKey());
      for (DataFileMeta file : candidates) {
        selection.fileNames_.add(file.fileName());
        selection.totalBytes_ += file.fileSize();
      }
    }
    return selection;
  }

  /**
   * Selects the buckets that a primary-key OPTIMIZE compacts. A bucket is selected if it
   * has at least two data files, or a data file that is not at the max level, because a
   * full compaction merges such a bucket into one file per level. The selection holds
   * every data file of the selected buckets, and the COMPACT snapshot replaces them all.
   */
  public static Selection selectBuckets(FileStoreTable table,
      @Nullable List<Map<String, String>> partitions) throws ImpalaRuntimeException {
    Optional<Snapshot> latest = table.latestSnapshot();
    Selection selection = new Selection(latest.isPresent() ? latest.get().id() : -1);
    if (!latest.isPresent()) return selection;
    int maxLevel = table.coreOptions().numLevels() - 1;
    Map<BucketKey, List<DataFileMeta>> files =
        planFiles(table, partitions, null).getFiles();
    for (Map.Entry<BucketKey, List<DataFileMeta>> entry : files.entrySet()) {
      List<DataFileMeta> bucketFiles = entry.getValue();
      boolean needsCompaction = bucketFiles.size() >= 2
          || bucketFiles.stream().anyMatch(f -> f.level() != maxLevel);
      if (!needsCompaction) continue;
      selection.buckets_.add(entry.getKey());
      for (DataFileMeta file : bucketFiles) {
        selection.fileNames_.add(file.fileName());
        selection.totalBytes_ += file.fileSize();
      }
    }
    return selection;
  }

  /**
   * Returns the partition spec of 'partition' as a map from partition key to the value
   * string that names the partition directory. Empty for an unpartitioned table.
   */
  public static Map<String, String> partitionSpec(FileStoreTable table,
      BinaryRow partition) {
    List<String> keys = table.partitionKeys();
    if (keys.isEmpty()) return Collections.emptyMap();
    CoreOptions options = table.coreOptions();
    InternalRowPartitionComputer computer = new InternalRowPartitionComputer(
        options.partitionDefaultName(), table.rowType().project(keys),
        keys.toArray(new String[0]), options.legacyPartitionName());
    return computer.generatePartValues(partition);
  }
}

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

import static org.apache.paimon.CoreOptions.INCREMENTAL_BETWEEN;
import static org.apache.paimon.CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE;
import static org.apache.paimon.CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP;
import static org.apache.paimon.CoreOptions.SCAN_MODE;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;

import org.apache.impala.analysis.TimeTravelSpec;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.paimon.CoreOptions.IncrementalBetweenScanMode;
import org.apache.paimon.CoreOptions.StartupMode;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;

/**
 * Represents a Paimon table referenced with a FOR SYSTEM_VERSION BETWEEN or
 * FOR SYSTEM_TIME BETWEEN clause. It reads the changes after the start bound
 * (exclusive) up to the end bound (inclusive), so the rows may be inserts, deletes
 * or updates, see ROW__KIND. The changelog files are read if the table has a
 * changelog producer, otherwise the newly written data files are read. The schema is
 * the schema of the end snapshot. Other methods are delegated to the base table.
 */
public class PaimonIncrementalTable extends SchemaAwareForwardingFePaimonTable
    implements FePaimonIncrementalSupport {
  private final TimeTravelSpec timeTravelSpec_;
  private final long startSnapshotId_;
  private final long endSnapshotId_;
  private final Table table_;

  public PaimonIncrementalTable(FePaimonTable base, TimeTravelSpec timeTravelSpec)
      throws AnalysisException {
    super(base);
    Preconditions.checkNotNull(timeTravelSpec);
    Preconditions.checkArgument(
        timeTravelSpec.getKind() == TimeTravelSpec.Kind.VERSION_BETWEEN
            || timeTravelSpec.getKind() == TimeTravelSpec.Kind.TIME_BETWEEN);
    timeTravelSpec_ = timeTravelSpec;
    Table baseApiTable = base.getPaimonApiTable();
    if (!(baseApiTable instanceof FileStoreTable)) {
      throw new AnalysisException(String.format(
          "Incremental read is not supported for Paimon table %s", base.getFullName()));
    }
    FileStoreTable fileStoreTable = (FileStoreTable) baseApiTable;
    if (timeTravelSpec.getKind() == TimeTravelSpec.Kind.TIME_BETWEEN) {
      Snapshot endSnapshot = resolveEndSnapshotForTime(fileStoreTable);
      endSnapshotId_ = endSnapshot.id();
      Snapshot startSnapshot = fileStoreTable.snapshotManager().earlierOrEqualTimeMills(
          timeTravelSpec.getAsOfMillis());
      // Start is exclusive; if no snapshot is at or before the start time, use the id
      // right before the earliest live snapshot (same convention as snapshot BETWEEN).
      if (startSnapshot == null) {
        Long earliest = fileStoreTable.snapshotManager().earliestSnapshotId();
        startSnapshotId_ = earliest == null ? -1 : earliest - 1;
      } else {
        startSnapshotId_ = startSnapshot.id();
      }
      try {
        table_ = fileStoreTable
            .copy(fileStoreTable.schemaManager().schema(endSnapshot.schemaId()))
            .copy(ImmutableMap.of(
                SCAN_MODE.key(), StartupMode.INCREMENTAL.toString(),
                INCREMENTAL_BETWEEN_TIMESTAMP.key(),
                timeTravelSpec.getAsOfMillis() + "," + timeTravelSpec.getEndMillis(),
                INCREMENTAL_BETWEEN_SCAN_MODE.key(),
                IncrementalBetweenScanMode.AUTO.toString()));
        readSchema(table_);
      } catch (ImpalaRuntimeException | RuntimeException e) {
        throw new AnalysisException(String.format(
            "Failed to read changes between %s and %s of Paimon table %s",
            timeTravelSpec.toTimeString(), timeTravelSpec.toEndTimeString(),
            base.getFullName()), e);
      }
      return;
    }

    startSnapshotId_ = resolveVersionBound(
        fileStoreTable, timeTravelSpec.getStartVersion(), timeTravelSpec.getAsOfTag(),
        /*isEnd=*/false);
    endSnapshotId_ = resolveVersionBound(
        fileStoreTable, timeTravelSpec.getEndVersion(), timeTravelSpec.getEndTag(),
        /*isEnd=*/true);
    if (startSnapshotId_ >= endSnapshotId_) {
      throw new AnalysisException(String.format(
          "The start version must be less than the end version in "
              + "FOR SYSTEM_VERSION BETWEEN: %d >= %d",
          startSnapshotId_, endSnapshotId_));
    }
    Snapshot endSnapshot = checkSnapshots(fileStoreTable);
    try {
      table_ = fileStoreTable
          .copy(fileStoreTable.schemaManager().schema(endSnapshot.schemaId()))
          .copy(ImmutableMap.of(
              SCAN_MODE.key(), StartupMode.INCREMENTAL.toString(),
              INCREMENTAL_BETWEEN.key(), startSnapshotId_ + "," + endSnapshotId_,
              INCREMENTAL_BETWEEN_SCAN_MODE.key(),
              IncrementalBetweenScanMode.AUTO.toString()));
      readSchema(table_);
    } catch (ImpalaRuntimeException | RuntimeException e) {
      throw new AnalysisException(String.format(
          "Failed to read snapshots %d to %d of Paimon table %s", startSnapshotId_,
          endSnapshotId_, base.getFullName()), e);
    }
  }

  private Snapshot resolveEndSnapshotForTime(FileStoreTable table)
      throws AnalysisException {
    Snapshot endSnapshot = table.snapshotManager().earlierOrEqualTimeMills(
        timeTravelSpec_.getEndMillis());
    if (endSnapshot == null) {
      throw new AnalysisException(String.format(
          "Cannot find a snapshot older than %s for Paimon table %s",
          timeTravelSpec_.toEndTimeString(), getBase().getFullName()));
    }
    return endSnapshot;
  }

  private long resolveVersionBound(FileStoreTable table, long version, String tag,
      boolean isEnd) throws AnalysisException {
    if (tag != null) {
      TagManager tagManager = table.tagManager();
      if (!tagManager.tagExists(tag)) {
        throw new AnalysisException(String.format(
            "Cannot find tag '%s' for Paimon table %s", tag, getBase().getFullName()));
      }
      Tag resolved = tagManager.getOrThrow(tag);
      return resolved.trimToSnapshot().id();
    }
    SnapshotManager snapshotManager = table.snapshotManager();
    if (isEnd) {
      if (!snapshotManager.snapshotExists(version)) {
        throw new AnalysisException(String.format(
            "Cannot find snapshot with id %d for Paimon table %s", version,
            getBase().getFullName()));
      }
      return version;
    }
    Long earliest = snapshotManager.earliestSnapshotId();
    if (!snapshotManager.snapshotExists(version)
        && (earliest == null || version != earliest - 1)) {
      throw new AnalysisException(String.format(
          "Cannot find snapshot with id %d for Paimon table %s", version,
          getBase().getFullName()));
    }
    return version;
  }

  /**
   * Checks that the end snapshot exists and that the changes after the start snapshot
   * are available, i.e. the start snapshot exists or is right before the earliest one.
   * Returns the end snapshot.
   */
  private Snapshot checkSnapshots(FileStoreTable table) throws AnalysisException {
    SnapshotManager snapshotManager = table.snapshotManager();
    Preconditions.checkState(snapshotManager.snapshotExists(endSnapshotId_));
    Long earliest = snapshotManager.earliestSnapshotId();
    if (!snapshotManager.snapshotExists(startSnapshotId_)
        && (earliest == null || startSnapshotId_ != earliest - 1)) {
      throw new AnalysisException(String.format(
          "Cannot find snapshot with id %d for Paimon table %s", startSnapshotId_,
          getBase().getFullName()));
    }
    return snapshotManager.snapshot(endSnapshotId_);
  }

  public TimeTravelSpec getTimeTravelSpec() { return timeTravelSpec_; }

  @Override
  public Table getPaimonApiTable() { return table_; }

  @Override
  public long startSnapshotId() { return startSnapshotId_; }

  @Override
  public long endSnapshotId() { return endSnapshotId_; }
}

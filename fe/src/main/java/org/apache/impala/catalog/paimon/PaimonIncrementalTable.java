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
import org.apache.paimon.utils.SnapshotManager;

/**
 * Represents a Paimon table referenced with a FOR SYSTEM_VERSION BETWEEN clause. It reads
 * the changes of the snapshots after the start snapshot (exclusive) up to the end
 * snapshot (inclusive), so the rows may be inserts, deletes or updates, see ROW__KIND.
 * The changelog files are read if the table has a changelog producer, otherwise the newly
 * written data files are read.
 * The schema is the schema of the end snapshot. Other methods are delegated to the base
 * table.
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
        timeTravelSpec.getKind() == TimeTravelSpec.Kind.VERSION_BETWEEN);
    timeTravelSpec_ = timeTravelSpec;
    startSnapshotId_ = timeTravelSpec.getStartVersion();
    endSnapshotId_ = timeTravelSpec.getEndVersion();
    Table baseApiTable = base.getPaimonApiTable();
    if (!(baseApiTable instanceof FileStoreTable)) {
      throw new AnalysisException(String.format(
          "Incremental read is not supported for Paimon table %s", base.getFullName()));
    }
    FileStoreTable fileStoreTable = (FileStoreTable) baseApiTable;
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

  /**
   * Checks that the end snapshot exists and that the changes after the start snapshot
   * are available, i.e. the start snapshot exists or is right before the earliest one.
   * Returns the end snapshot.
   */
  private Snapshot checkSnapshots(FileStoreTable table) throws AnalysisException {
    SnapshotManager snapshotManager = table.snapshotManager();
    if (!snapshotManager.snapshotExists(endSnapshotId_)) {
      throw new AnalysisException(String.format(
          "Cannot find snapshot with id %d for Paimon table %s", endSnapshotId_,
          getBase().getFullName()));
    }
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

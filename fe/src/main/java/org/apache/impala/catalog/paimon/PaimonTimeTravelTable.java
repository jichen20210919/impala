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

import static org.apache.paimon.CoreOptions.SCAN_SNAPSHOT_ID;
import static org.apache.paimon.CoreOptions.SCAN_TAG_NAME;

import com.google.common.base.Preconditions;

import org.apache.impala.analysis.TimeTravelSpec;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;

import java.util.Collections;

/**
 * Represents a Paimon table involved in Time Travel. The Paimon API table is copied
 * with 'scan.snapshot-id' or 'scan.tag-name' set to the resolved snapshot/tag, so both
 * planning and the schema reflect that snapshot. Other methods are delegated to the
 * base table.
 */
public class PaimonTimeTravelTable extends SchemaAwareForwardingFePaimonTable
    implements FePaimonSnapshotSupport {
  private final TimeTravelSpec timeTravelSpec_;
  private final long snapshotId_;
  private final String tagName_;
  private final Table table_;

  public PaimonTimeTravelTable(FePaimonTable base, TimeTravelSpec timeTravelSpec)
      throws AnalysisException {
    super(base);
    Preconditions.checkNotNull(timeTravelSpec);
    timeTravelSpec_ = timeTravelSpec;
    Table baseApiTable = base.getPaimonApiTable();
    if (!(baseApiTable instanceof FileStoreTable)) {
      throw new AnalysisException(String.format(
          "Time travel is not supported for Paimon table %s", base.getFullName()));
    }
    FileStoreTable fileStoreTable = (FileStoreTable) baseApiTable;
    if (timeTravelSpec.getKind() == TimeTravelSpec.Kind.VERSION_AS_OF
        && timeTravelSpec.hasTag()) {
      tagName_ = timeTravelSpec.getAsOfTag();
      snapshotId_ = resolveTagSnapshotId(fileStoreTable, tagName_);
      try {
        table_ = baseApiTable.copy(
            Collections.singletonMap(SCAN_TAG_NAME.key(), tagName_));
        readSchema(table_);
      } catch (ImpalaRuntimeException | RuntimeException e) {
        throw new AnalysisException(String.format(
            "Failed to load tag '%s' of Paimon table %s", tagName_,
            base.getFullName()), e);
      }
      return;
    }
    tagName_ = null;
    snapshotId_ = resolveSnapshotId(fileStoreTable);
    try {
      table_ = baseApiTable.copy(
          Collections.singletonMap(SCAN_SNAPSHOT_ID.key(), String.valueOf(snapshotId_)));
      readSchema(table_);
    } catch (ImpalaRuntimeException | RuntimeException e) {
      throw new AnalysisException(String.format(
          "Failed to load snapshot %d of Paimon table %s", snapshotId_,
          base.getFullName()), e);
    }
  }

  private long resolveTagSnapshotId(FileStoreTable table, String tagName)
      throws AnalysisException {
    TagManager tagManager = table.tagManager();
    if (!tagManager.tagExists(tagName)) {
      throw new AnalysisException(String.format(
          "Cannot find tag '%s' for Paimon table %s", tagName, getBase().getFullName()));
    }
    Tag tag = tagManager.getOrThrow(tagName);
    return tag.trimToSnapshot().id();
  }

  private long resolveSnapshotId(FileStoreTable table) throws AnalysisException {
    SnapshotManager snapshotManager = table.snapshotManager();
    if (timeTravelSpec_.getKind() == TimeTravelSpec.Kind.VERSION_AS_OF) {
      long version = timeTravelSpec_.getAsOfVersion();
      if (!snapshotManager.snapshotExists(version)) {
        throw new AnalysisException(String.format(
            "Cannot find snapshot with id %d for Paimon table %s", version,
            getBase().getFullName()));
      }
      return version;
    }
    Preconditions.checkState(timeTravelSpec_.getKind() == TimeTravelSpec.Kind.TIME_AS_OF);
    Snapshot snapshot =
        snapshotManager.earlierOrEqualTimeMills(timeTravelSpec_.getAsOfMillis());
    if (snapshot == null) {
      throw new AnalysisException(String.format(
          "Cannot find a snapshot older than %s for Paimon table %s",
          timeTravelSpec_.toTimeString(), getBase().getFullName()));
    }
    return snapshot.id();
  }

  public TimeTravelSpec getTimeTravelSpec() { return timeTravelSpec_; }

  public String getTagName() { return tagName_; }

  @Override
  public Table getPaimonApiTable() { return table_; }

  @Override
  public long snapshotId() { return snapshotId_; }
}

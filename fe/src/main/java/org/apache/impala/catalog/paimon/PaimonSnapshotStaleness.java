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

import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

/**
 * Detects when Impala's cached Paimon catalog snapshot lags the table on disk.
 * Scan planning still opens the latest snapshot through the Paimon API for
 * splits; a stale catalog mainly affects Impala schema/stats and NATIVE file
 * metadata until {@code REFRESH} or an HMS event reloads the table.
 */
public final class PaimonSnapshotStaleness {
  private PaimonSnapshotStaleness() {}

  /**
   * Returns the disk latest snapshot id when it differs from the catalog id,
   * otherwise null. Time-travel and incremental tables are never considered
   * stale.
   */
  public static Long staleDiskSnapshotId(FePaimonTable table) {
    if (table == null) return null;
    if (table instanceof FePaimonSnapshotSupport
        || table instanceof FePaimonIncrementalSupport
        || table instanceof FePaimonBranchSupport) {
      return null;
    }
    if (!(table instanceof PaimonTable)) return null;
    long catalogId = ((PaimonTable) table).getCatalogSnapshotId();
    Table api = table.getPaimonApiTable();
    if (!(api instanceof DataTable)) return null;
    Long diskId = ((DataTable) api).snapshotManager().latestSnapshotId();
    if (diskId == null || diskId == catalogId) return null;
    return diskId;
  }

  /**
   * Reloads the FileStoreTable handle from the HMS location so planning uses a
   * current API object. Returns null when the table cannot be reloaded.
   */
  public static FileStoreTable reloadApiTable(FePaimonTable table) {
    if (table == null || table.getMetaStoreTable() == null) return null;
    try {
      Table reloaded = PaimonUtil.createFileStoreTable(table.getMetaStoreTable());
      return reloaded instanceof FileStoreTable ? (FileStoreTable) reloaded : null;
    } catch (Exception e) {
      return null;
    }
  }
}

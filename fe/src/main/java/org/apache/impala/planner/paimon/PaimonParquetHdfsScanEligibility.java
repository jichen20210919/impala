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

package org.apache.impala.planner.paimon;

import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.catalog.paimon.FePaimonBranchSupport;
import org.apache.impala.catalog.paimon.FePaimonIncrementalSupport;
import org.apache.impala.catalog.paimon.FePaimonMetaSupport;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonSearchTable;
import org.apache.impala.catalog.paimon.PaimonTimeTravelTable;
import org.apache.impala.thrift.TVirtualColumnType;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.Split;

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Gates for routing append-only Parquet Paimon scans through {@code HdfsParquetScanner}.
 * A null return means the Layer 2 HDFS Parquet path is allowed. Any other return is a
 * short reason to keep {@link org.apache.impala.planner.PaimonScanNode}.
 */
public final class PaimonParquetHdfsScanEligibility {
  private PaimonParquetHdfsScanEligibility() {}

  /**
   * Returns null when {@code table} / {@code splits} can use Impala's Parquet scanner.
   * {@code tupleDesc} may be null when only table/split gates are checked in tests.
   */
  public static String fallbackReason(
      FePaimonTable table, List<Split> splits, TupleDescriptor tupleDesc) {
    if (table == null) return "missing table";
    if (table.getFeFsTable() == null) return "no hdfs table bridge";
    if (table instanceof FePaimonMetaSupport) return "metadata table";
    if (table instanceof FePaimonIncrementalSupport) return "incremental read";
    if (table instanceof FePaimonBranchSupport) return "branch table";
    if (table instanceof PaimonTimeTravelTable) return "time travel";
    if (table instanceof PaimonSearchTable) return "search table";

    Table apiTable = table.getPaimonApiTable();
    if (!(apiTable instanceof DataTable)) return "not a data table";
    DataTable dataTable = (DataTable) apiTable;

    if (dataTable.primaryKeys() != null && !dataTable.primaryKeys().isEmpty()) {
      return "primary-key table";
    }

    Map<String, String> options =
        dataTable.options() == null ? Collections.emptyMap() : dataTable.options();
    CoreOptions coreOptions = new CoreOptions(options);
    // Impala enables deletion-vectors by default at CREATE TABLE time. Only reject when
    // planned splits actually carry deletion files (checked in splitReason).

    String fileFormat = coreOptions.fileFormatString();
    if (fileFormat != null && !fileFormat.isEmpty()
        && !"parquet".equalsIgnoreCase(fileFormat)) {
      return "format:" + fileFormat.toLowerCase(Locale.ROOT);
    }

    String reason = virtualColumnReason(tupleDesc);
    if (reason != null) return reason;
    return splitReason(splits);
  }

  private static String virtualColumnReason(TupleDescriptor tupleDesc) {
    if (tupleDesc == null) return null;
    for (SlotDescriptor slot : tupleDesc.getSlots()) {
      if (!slot.isMaterialized() || !slot.isVirtualColumn()) continue;
      TVirtualColumnType type = slot.getVirtualColumnType();
      // INPUT__FILE__NAME / FILE__POSITION are filled by HdfsParquetScanner.
      if (type == TVirtualColumnType.INPUT_FILE_NAME
          || type == TVirtualColumnType.FILE_POSITION) {
        continue;
      }
      // ROW__KIND and other Paimon-only virtuals need paimon-cpp / JNI.
      return "virtual-column:" + type.name().toLowerCase(Locale.ROOT);
    }
    return null;
  }

  private static String splitReason(List<Split> splits) {
    if (splits == null) return "no splits";
    for (Split split : splits) {
      if (split == null) return "null split";
      Split inner = split;
      if (split instanceof IndexedSplit) return "index-split";
      if (inner instanceof FallbackReadFileStoreTable.FallbackDataSplit) {
        return "fallback-split";
      }
      if (!(inner instanceof DataSplit)) return "non-data-split";
      DataSplit dataSplit = (DataSplit) inner;
      // When deletion-vectors.enabled=true, Paimon may still return a present list of
      // null entries (one per data file) with no actual deletes. Only real DV files
      // force the legacy scan path.
      if (dataSplit.deletionFiles().isPresent()) {
        for (DeletionFile deletionFile : dataSplit.deletionFiles().get()) {
          if (deletionFile != null) return "deletion-files";
        }
      }
      List<DataFileMeta> files = dataSplit.dataFiles();
      if (files == null) continue;
      for (DataFileMeta meta : files) {
        if (meta == null) continue;
        String format = meta.fileFormat();
        if (format != null && !format.isEmpty()
            && !"parquet".equalsIgnoreCase(format)) {
          return "format:" + format.toLowerCase(Locale.ROOT);
        }
      }
    }
    return null;
  }
}

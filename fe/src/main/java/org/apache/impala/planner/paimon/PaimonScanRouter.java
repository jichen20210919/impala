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

import com.google.common.collect.ImmutableSet;

import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.thrift.TPaimonScanTypeMode;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BlobType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimeType;
import org.apache.paimon.types.VariantType;
import org.apache.paimon.types.VectorType;

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Chooses whether a Paimon batch scan can use the native reader. A null return
 * means native. Any other return is a short reason for the JNI reader, shown in
 * EXPLAIN. AUTO and NATIVE use the same gates. JNI is a hard override.
 *
 * The decision is for the whole scan. Impala plans one scanner per scan node.
 */
public final class PaimonScanRouter {
  /** EXPLAIN reason when PAIMON_SCAN_TYPE=JNI overrides the router. */
  public static final String JNI_OVERRIDE_REASON = "paimon_scan_type is jni";

  /** Primary-key bucket -1. Append-only bucket -1 is unaware and stays native. */
  private static final int DYNAMIC_BUCKET = -1;

  /** Postpone bucket mode. */
  private static final int POSTPONE_BUCKET = -2;

  /**
   * Substring of {@link CoreOptions#MAP_SHARED_SHREDDING_MAX_COLUMNS} and
   * {@link CoreOptions#MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY}. Field-level
   * keys use the same token.
   */
  private static final String SHARED_SHREDDING = "shared-shredding";

  /** Data file formats the bundled native reader is known to scan. */
  private static final Set<String> NATIVE_FORMATS =
      ImmutableSet.of("parquet", "orc", "avro");

  private PaimonScanRouter() {}

  /**
   * Returns null when {@code table} can be scanned natively. {@code splits} may
   * be null when the caller has no planned splits yet.
   */
  public static String nativeFallbackReason(DataTable table, List<PaimonSplit> splits) {
    String location = table.location() == null ? null : table.location().toString();
    return nativeFallbackReason(table, splits, location);
  }

  /**
   * Returns {@link #JNI_OVERRIDE_REASON} immediately when {@code mode} is JNI.
   * AUTO and NATIVE evaluate the table gates.
   */
  public static String nativeFallbackReason(
      TPaimonScanTypeMode mode, DataTable table, List<PaimonSplit> splits) {
    if (mode == TPaimonScanTypeMode.JNI) return JNI_OVERRIDE_REASON;
    return nativeFallbackReason(table, splits);
  }

  /**
   * Same gates as {@link #nativeFallbackReason(DataTable, List)}, using
   * {@code location} instead of the table path. Tests use this to check a
   * filesystem scheme without moving the table.
   */
  static String nativeFallbackReason(
      DataTable table, List<PaimonSplit> splits, String location) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    CoreOptions coreOptions = new CoreOptions(options);

    String reason = metastoreReason(options);
    if (reason != null) return reason;

    boolean primaryKey =
        table.primaryKeys() != null && !table.primaryKeys().isEmpty();
    int bucket = coreOptions.bucket();
    if (primaryKey && bucket == DYNAMIC_BUCKET) return "bucket:dynamic";
    if (bucket == POSTPONE_BUCKET && hasSharedShredding(options)) {
      return "map-shredding:postpone";
    }

    String fileFormat = coreOptions.fileFormatString();
    reason = typeReason(table.rowType(), primaryKey, fileFormat);
    if (reason != null) return reason;

    reason = formatReason(fileFormat);
    if (reason != null) return reason;
    reason = perLevelFormatReason(coreOptions);
    if (reason != null) return reason;
    reason = indexSplitReason(options, primaryKey, splits);
    if (reason != null) return reason;
    reason = splitFormatReason(splits);
    if (reason != null) return reason;
    return fileSystemReason(location);
  }

  /**
   * Global index reads use {@link IndexedSplit}. paimon-cpp reads them only on
   * data-evolution tables and only without scores. Primary-key indexed splits have no
   * raw reader in paimon-cpp.
   */
  private static String indexSplitReason(
      Map<String, String> options, boolean primaryKey, List<PaimonSplit> splits) {
    if (splits == null) return null;
    boolean hasIndexed = false;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      if (paimonSplit.hasIndexedSplit()) hasIndexed = true;
      if (paimonSplit.hasScoredIndexedSplit()) return "index-split:scores";
    }
    if (!hasIndexed) return null;
    if (primaryKey) return "index-split:primary-key";
    if (!dataEvolutionEnabled(options)) return "index-split:not-data-evolution";
    return null;
  }

  private static boolean dataEvolutionEnabled(Map<String, String> options) {
    String value = options.get(CoreOptions.DATA_EVOLUTION_ENABLED.key());
    return value != null && Boolean.parseBoolean(value);
  }

  /** TG15: paimon-cpp rejects metastore-partitioned tables. */
  private static String metastoreReason(Map<String, String> options) {
    String value = options.get(CoreOptions.METASTORE_PARTITIONED_TABLE.key());
    if (value != null && Boolean.parseBoolean(value)) {
      return "metastore-partitioned";
    }
    return null;
  }

  private static boolean hasSharedShredding(Map<String, String> options) {
    for (String key : options.keySet()) {
      if (key != null && key.toLowerCase(Locale.ROOT).contains(SHARED_SHREDDING)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Walks the full table schema. The native reader receives that schema, including
   * columns the query does not project.
   */
  private static String typeReason(
      DataType type, boolean primaryKey, String fileFormat) {
    if (type == null) return null;
    if (type instanceof TimeType) {
      // Mapped to STRING in Impala; native TIME materialization is not wired.
      return "type:time";
    }
    if (type instanceof LocalZonedTimestampType) {
      // Lance is the only format called out as native for TIMESTAMP_LTZ. This
      // build still rejects Lance below, so a Lance table stays on JNI.
      if (fileFormat == null || !"lance".equalsIgnoreCase(fileFormat)) {
        return "type:timestamp-ltz";
      }
      return null;
    }
    if (type instanceof VectorType) return "type:vector";
    if (type instanceof VariantType) return "type:variant";
    if (type instanceof BlobType) return "type:blob";
    if (type instanceof ArrayType) {
      return typeReason(((ArrayType) type).getElementType(), primaryKey, fileFormat);
    }
    if (type instanceof MultisetType) {
      return typeReason(
          ((MultisetType) type).getElementType(), primaryKey, fileFormat);
    }
    if (type instanceof MapType) {
      MapType mapType = (MapType) type;
      String reason = typeReason(mapType.getKeyType(), primaryKey, fileFormat);
      if (reason != null) return reason;
      return typeReason(mapType.getValueType(), primaryKey, fileFormat);
    }
    if (type instanceof RowType) {
      for (DataField field : ((RowType) type).getFields()) {
        String reason = typeReason(field.type(), primaryKey, fileFormat);
        if (reason != null) return reason;
      }
    }
    return null;
  }

  private static String perLevelFormatReason(CoreOptions coreOptions) {
    Map<Integer, String> perLevel = coreOptions.fileFormatPerLevel();
    if (perLevel == null) return null;
    for (String format : perLevel.values()) {
      String reason = formatReason(format);
      if (reason != null) return reason;
    }
    return null;
  }

  private static String splitFormatReason(List<PaimonSplit> splits) {
    if (splits == null) return null;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        Split inner = split;
        if (split instanceof IndexedSplit) inner = ((IndexedSplit) split).dataSplit();
        if (!(inner instanceof DataSplit)) continue;
        List<DataFileMeta> files = ((DataSplit) inner).dataFiles();
        if (files == null) continue;
        for (DataFileMeta meta : files) {
          if (meta == null) continue;
          String reason = formatReason(meta.fileFormat());
          if (reason != null) return reason;
        }
      }
    }
    return null;
  }

  /** Null or empty means the default Parquet format. */
  private static String formatReason(String format) {
    if (format == null || format.isEmpty()) return null;
    String normalized = format.toLowerCase(Locale.ROOT);
    if (NATIVE_FORMATS.contains(normalized)) return null;
    return "format:" + normalized;
  }

  /**
   * Native scans read through Impala's IO manager, so any scheme Impala already
   * recognizes is allowed. A path with no scheme uses the default filesystem.
   */
  private static String fileSystemReason(String location) {
    String scheme = schemeOf(location);
    if (scheme == null) return null;
    if (FileSystemUtil.FsType.getFsType(scheme) == null) {
      return "fs:" + scheme;
    }
    return null;
  }

  private static String schemeOf(String location) {
    if (location == null || location.isEmpty()) return null;
    int separator = location.indexOf("://");
    if (separator > 0) {
      return location.substring(0, separator).toLowerCase(Locale.ROOT);
    }
    // file:/tmp and other single-slash URIs.
    int colon = location.indexOf(':');
    if (colon > 0 && colon + 1 < location.length()
        && location.charAt(colon + 1) == '/') {
      return location.substring(0, colon).toLowerCase(Locale.ROOT);
    }
    return null;
  }
}

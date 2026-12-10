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

import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.thrift.TPaimonWriteTypeMode;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.ChangelogProducer;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;

import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Chooses whether a Paimon INSERT can use the native paimon-cpp writer.
 * A null return means native. Any other return is a short reason for the JNI
 * writer (EXPLAIN / profile). AUTO and NATIVE share the same gates; JNI is a
 * hard override.
 *
 * <p>Gates follow Operation Routing v2.1 WM/TG rows, adapted for Impala (HMS +
 * Impala FS injection; catalogd Java commit). AUTO native cells: WM1 append
 * unaware/fixed-bucket, WM2/WM8/WM9 PK fixed-bucket (including DV/lookup via
 * write-only options). Hard JNI: WM5/WM6/WM21, changelog-producer=input, and
 * converter/FS/format gates.
 */
public final class PaimonWriteRouter {
  /** EXPLAIN reason when PAIMON_WRITE_TYPE=JNI overrides the router. */
  public static final String JNI_OVERRIDE_REASON = "paimon_write_type is jni";

  private static final int DYNAMIC_BUCKET = -1;
  private static final int POSTPONE_BUCKET = -2;

  private static final Set<String> NATIVE_FORMATS =
      ImmutableSet.of("parquet", "orc", "avro");

  private PaimonWriteRouter() {}

  /**
   * Returns null when {@code table} can be written natively under AUTO/NATIVE.
   */
  public static String nativeFallbackReason(FileStoreTable table) {
    String location = table.location() == null ? null : table.location().toString();
    return nativeFallbackReason(table, location);
  }

  /**
   * Returns {@link #JNI_OVERRIDE_REASON} when {@code mode} is JNI; otherwise the
   * table gates.
   */
  public static String nativeFallbackReason(
      TPaimonWriteTypeMode mode, FileStoreTable table) {
    if (mode == TPaimonWriteTypeMode.JNI) return JNI_OVERRIDE_REASON;
    return nativeFallbackReason(table);
  }

  /**
   * Same gates as {@link #nativeFallbackReason(FileStoreTable)}, using
   * {@code location} for the filesystem check (tests inject schemes).
   */
  static String nativeFallbackReason(FileStoreTable table, String location) {
    Map<String, String> options =
        table.options() == null ? Collections.emptyMap() : table.options();
    CoreOptions coreOptions = new CoreOptions(options);

    String reason = metastoreReason(options);
    if (reason != null) return reason;

    boolean primaryKey = !table.primaryKeys().isEmpty();
    int bucket = coreOptions.bucket();
    BucketMode bucketMode = table.bucketMode();

    // WM5 / TG1: dynamic-bucket PK has no cpp write path.
    if (primaryKey && bucket == DYNAMIC_BUCKET) return "bucket:dynamic";
    // WM3: postpone stays on JNI for Impala INSERT (JNI writer also rejects it).
    if (bucket == POSTPONE_BUCKET || bucketMode == BucketMode.POSTPONE_MODE) {
      return "bucket:postpone";
    }
    // changelog-producer=input is rejected by the JNI writer and has no native path.
    if (coreOptions.changelogProducer() == ChangelogProducer.INPUT) {
      return "changelog:input";
    }
    // WM6 / TG2: cross-partition upsert requires dynamic bucket.
    if (primaryKey && isCrossPartitionUpsert(table, options)) {
      return "cross-partition";
    }

    // AUTO native: append UNAWARE/HASH_FIXED (WM1) or PK HASH_FIXED (WM2).
    if (bucketMode != BucketMode.BUCKET_UNAWARE
        && bucketMode != BucketMode.HASH_FIXED) {
      return "bucket-mode:" + bucketMode.name().toLowerCase(Locale.ROOT);
    }
    if (primaryKey && bucketMode != BucketMode.HASH_FIXED) {
      return "bucket-mode:" + bucketMode.name().toLowerCase(Locale.ROOT);
    }

    reason = converterTypeReason(table);
    if (reason != null) return reason;

    reason = formatReason(coreOptions.fileFormatString());
    if (reason != null) return reason;

    return fileSystemReason(location);
  }

  /**
   * True when NATIVE mode must REJECT because the table is not native-eligible.
   * Callers should surface {@code reason} as an AnalysisException / planning error.
   */
  public static boolean mustRejectNative(
      TPaimonWriteTypeMode mode, String fallbackReason) {
    return mode == TPaimonWriteTypeMode.NATIVE && fallbackReason != null
        && !JNI_OVERRIDE_REASON.equals(fallbackReason);
  }

  private static boolean isCrossPartitionUpsert(
      FileStoreTable table, Map<String, String> options) {
    // Cross-partition upsert when PK does not contain all partition keys.
    if (table.partitionKeys().isEmpty()) return false;
    return !table.primaryKeys().containsAll(table.partitionKeys());
  }

  private static String metastoreReason(Map<String, String> options) {
    String value = options.get(CoreOptions.METASTORE_PARTITIONED_TABLE.key());
    if (value != null && Boolean.parseBoolean(value)) {
      return "metastore-partitioned";
    }
    return null;
  }

  private static String converterTypeReason(FileStoreTable table) {
    // Native sink reuses PaimonRowBatchConverter; inherit JNI converter gates.
    String reason = PaimonWriteUtil.getUnsupportedConverterColumnReason(table);
    if (reason == null) return null;
    // Map to short EXPLAIN codes where possible.
    for (DataField field : table.rowType().getFields()) {
      DataTypeRoot root = field.type().getTypeRoot();
      if (root == DataTypeRoot.TIME_WITHOUT_TIME_ZONE) {
        if (!table.primaryKeys().isEmpty()) return "type:time-on-pk";
        return "type:time";
      }
      if (root == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
        return "type:timestamp-ltz";
      }
    }
    return reason;
  }

  private static String formatReason(String format) {
    if (format == null || format.isEmpty()) return null;
    String normalized = format.toLowerCase(Locale.ROOT);
    if (NATIVE_FORMATS.contains(normalized)) return null;
    return "format:" + normalized;
  }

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
    int slash = location.indexOf(':');
    if (slash > 0 && location.regionMatches(slash, ":/", 0, 2)) {
      return location.substring(0, slash).toLowerCase(Locale.ROOT);
    }
    return null;
  }
}

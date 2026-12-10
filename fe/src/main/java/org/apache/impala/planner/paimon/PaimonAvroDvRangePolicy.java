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

package org.apache.impala.planner.paimon;

import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Full-file range rule for Avro files that carry a Paimon deletion vector.
 * Each such file must be one raw range {@code [0, fileSize)}. A partial byte
 * range or more than one range for the same path is ineligible until a block
 * row-position index exists. Parquet and ORC files are not restricted here.
 * The scanner uses the same full-file test in {@code AvroFileRowPosition}.
 */
public final class PaimonAvroDvRangePolicy {
  public static final String PARTIAL_RANGE =
      "UNSUPPORTED_DELETION_VECTOR:avro:partial-range";
  public static final String MULTI_RANGE =
      "UNSUPPORTED_DELETION_VECTOR:avro:multi-range";

  /** One raw byte range of an Avro file that has a deletion vector. */
  public static final class Range {
    public final String path;
    public final long offset;
    public final long length;
    public final long fileSize;

    public Range(String path, long offset, long length, long fileSize) {
      this.path = path;
      this.offset = offset;
      this.length = length;
      this.fileSize = fileSize;
    }
  }

  private PaimonAvroDvRangePolicy() {}

  /**
   * True for an Avro file with a deletion vector. The scan planner emits one
   * range covering the whole file. Other files keep their normal splits.
   */
  public static boolean requiresFullFileScanRange(boolean avro,
      boolean hasDeletionVector) {
    return avro && hasDeletionVector;
  }

  /** True when the range is the whole file. Offset is not a row position. */
  public static boolean isFullFile(long offset, long length, long fileSize) {
    return fileSize >= 0 && offset == 0L && length == fileSize;
  }

  /**
   * Null when {@code ranges} is exactly one full-file range. Empty input is
   * not an Avro+DV file.
   */
  public static String rejectionForFile(List<Range> ranges) {
    if (ranges == null || ranges.isEmpty()) return null;
    if (ranges.size() != 1) return MULTI_RANGE;
    Range range = ranges.get(0);
    if (range == null || !isFullFile(range.offset, range.length, range.fileSize)) {
      return PARTIAL_RANGE;
    }
    return null;
  }

  /**
   * Null when every Avro file with a deletion vector is one full-file range.
   * Avro files without a deletion vector are ignored.
   */
  public static String rejection(List<PaimonSplit> splits) {
    Map<String, List<Range>> byPath = avroDvRanges(splits);
    for (List<Range> ranges : byPath.values()) {
      String reason = rejectionForFile(ranges);
      if (reason != null) return reason;
    }
    return null;
  }

  /** True when any planned raw file is Avro. */
  public static boolean containsAvro(List<PaimonSplit> splits) {
    if (splits == null) return false;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        if (!(split instanceof DataSplit)) continue;
        Optional<List<RawFile>> raws = ((DataSplit) split).convertToRawFiles();
        if (!raws.isPresent()) continue;
        for (RawFile raw : raws.get()) {
          if (raw != null && isAvro(raw.format())) return true;
        }
      }
    }
    return false;
  }

  private static Map<String, List<Range>> avroDvRanges(List<PaimonSplit> splits) {
    Map<String, List<Range>> byPath = new LinkedHashMap<>();
    if (splits == null) return byPath;
    for (PaimonSplit paimonSplit : splits) {
      if (paimonSplit == null || paimonSplit.getSplit() == null) continue;
      for (Split split : paimonSplit.getSplit()) {
        if (!(split instanceof DataSplit)) continue;
        DataSplit dataSplit = (DataSplit) split;
        Optional<List<RawFile>> raws = dataSplit.convertToRawFiles();
        if (!raws.isPresent()) continue;
        List<DeletionFile> deletionFiles =
            dataSplit.deletionFiles().orElse(null);
        List<RawFile> files = raws.get();
        for (int i = 0; i < files.size(); ++i) {
          RawFile raw = files.get(i);
          if (raw == null || !isAvro(raw.format())) continue;
          if (!hasDeletionVector(deletionFiles, i)) continue;
          byPath.computeIfAbsent(raw.path(), unused -> new ArrayList<>()).add(
              new Range(raw.path(), raw.offset(), raw.length(), raw.fileSize()));
        }
      }
    }
    return byPath;
  }

  private static boolean hasDeletionVector(List<DeletionFile> deletionFiles, int index) {
    return deletionFiles != null && index < deletionFiles.size()
        && deletionFiles.get(index) != null;
  }

  private static boolean isAvro(String format) {
    return format != null && "avro".equals(format.toLowerCase(Locale.ROOT));
  }
}

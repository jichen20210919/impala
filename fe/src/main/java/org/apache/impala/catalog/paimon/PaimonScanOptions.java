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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import org.apache.impala.common.AnalysisException;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Parses and validates the PAIMON_SCAN_OPTIONS query option. The value is a list of
 * key=value pairs separated by ';' or ','. Only an allow-list of scan-related Paimon
 * options is accepted.
 */
public final class PaimonScanOptions {
  // Prefixes and exact keys permitted in PAIMON_SCAN_OPTIONS.
  private static final Set<String> ALLOWED_EXACT = ImmutableSet.of(
      "consumer-id",
      "read.batch-size");
  private static final Set<String> ALLOWED_PREFIXES = ImmutableSet.of(
      "scan.",
      "source.split.");

  private PaimonScanOptions() {}

  /**
   * Parses the option string into a map. Returns an empty map when the value is null
   * or blank. Throws AnalysisException for malformed pairs or disallowed keys.
   */
  public static Map<String, String> parse(String raw) throws AnalysisException {
    if (raw == null || raw.trim().isEmpty()) return Collections.emptyMap();
    Map<String, String> result = new LinkedHashMap<>();
    for (String part : Splitter.onPattern("[;,]").omitEmptyStrings().trimResults()
        .split(raw)) {
      int eq = part.indexOf('=');
      if (eq <= 0 || eq == part.length() - 1) {
        throw new AnalysisException(
            "Invalid PAIMON_SCAN_OPTIONS entry '" + part
                + "'; expected key=value pairs separated by ';' or ','");
      }
      String key = part.substring(0, eq).trim();
      String value = part.substring(eq + 1).trim();
      if (key.isEmpty() || value.isEmpty()) {
        throw new AnalysisException(
            "Invalid PAIMON_SCAN_OPTIONS entry '" + part
                + "'; expected key=value pairs separated by ';' or ','");
      }
      if (!isAllowed(key)) {
        throw new AnalysisException(
            "PAIMON_SCAN_OPTIONS key '" + key + "' is not allowed. Allowed keys are "
                + "scan.*, source.split.*, read.batch-size, and consumer-id.");
      }
      result.put(key, value);
    }
    return ImmutableMap.copyOf(result);
  }

  private static boolean isAllowed(String key) {
    String lower = key.toLowerCase(Locale.ROOT);
    if (ALLOWED_EXACT.contains(lower)) return true;
    for (String prefix : ALLOWED_PREFIXES) {
      if (lower.startsWith(prefix)) return true;
    }
    return false;
  }
}

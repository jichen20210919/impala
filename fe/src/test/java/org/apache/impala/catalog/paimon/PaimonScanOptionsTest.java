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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import org.apache.impala.common.AnalysisException;
import org.junit.Test;

import java.util.Map;

public class PaimonScanOptionsTest {
  @Test
  public void testParseAllowed() throws AnalysisException {
    Map<String, String> opts = PaimonScanOptions.parse(
        "scan.mode=latest;source.split.target-size=128MB,read.batch-size=1024;"
            + "consumer-id=c1");
    assertEquals("latest", opts.get("scan.mode"));
    assertEquals("128MB", opts.get("source.split.target-size"));
    assertEquals("1024", opts.get("read.batch-size"));
    assertEquals("c1", opts.get("consumer-id"));
  }

  @Test
  public void testParseEmpty() throws AnalysisException {
    assertTrue(PaimonScanOptions.parse(null).isEmpty());
    assertTrue(PaimonScanOptions.parse("").isEmpty());
    assertTrue(PaimonScanOptions.parse("  ").isEmpty());
  }

  @Test
  public void testRejectDisallowed() {
    try {
      PaimonScanOptions.parse("write-only=true");
      fail("expected AnalysisException");
    } catch (AnalysisException e) {
      assertTrue(e.getMessage().contains("not allowed"));
    }
  }

  @Test
  public void testRejectMalformed() {
    try {
      PaimonScanOptions.parse("scan.mode");
      fail("expected AnalysisException");
    } catch (AnalysisException e) {
      assertTrue(e.getMessage().contains("Invalid PAIMON_SCAN_OPTIONS"));
    }
  }
}

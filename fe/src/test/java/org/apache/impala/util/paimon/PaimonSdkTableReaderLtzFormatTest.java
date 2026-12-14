/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the "License"); you may not use this file
 * except in compliance with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and limitations
 * under the License.
 */

package org.apache.impala.util.paimon;

import static org.junit.Assert.assertEquals;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

/** LTZ01: SDK reader encodes TIMESTAMP_LTZ as deterministic UTC epoch micros. */
public class PaimonSdkTableReaderLtzFormatTest {
  @Test
  public void formatFieldValueLtzMicros() {
    DataField field = new DataField(0, "ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6));
    GenericRow row = new GenericRow(1);
    row.setField(0, Timestamp.fromEpochMillis(1_700_000_000_123L));
    String rendered = PaimonSdkTableReaderMain.formatFieldValue(field, row, 0);
    assertEquals("utc_micros:1700000000123000", rendered);
  }
}
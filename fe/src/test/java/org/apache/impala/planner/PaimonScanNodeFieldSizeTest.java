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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.impala.planner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.VarCharType;
import org.junit.Test;

public class PaimonScanNodeFieldSizeTest {
  @Test
  public void testBinaryUsesDefaultLengthNotMax() {
    BinaryType maxLen = DataTypes.BINARY(BinaryType.MAX_LENGTH);
    assertTrue(maxLen.defaultSize() > 1_000_000);
    assertEquals(BinaryType.DEFAULT_LENGTH,
        PaimonScanNode.estimatePaimonFieldPlannerSize(maxLen));
  }

  @Test
  public void testCharUsesDeclaredLength() {
    assertEquals(5, PaimonScanNode.estimatePaimonFieldPlannerSize(DataTypes.CHAR(5)));
  }

  @Test
  public void testVarcharUsesDeclaredLength() {
    assertEquals(100,
        PaimonScanNode.estimatePaimonFieldPlannerSize(DataTypes.VARCHAR(100)));
  }

  @Test
  public void testStringUsesPaimonDefaultSize() {
    VarCharType string = DataTypes.STRING();
    assertEquals(VarCharType.MAX_LENGTH, string.getLength());
    assertEquals(string.defaultSize(),
        PaimonScanNode.estimatePaimonFieldPlannerSize(string));
    assertTrue(string.defaultSize() < 1_000);
  }
}
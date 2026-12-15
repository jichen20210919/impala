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

package org.apache.impala.catalog.paimon;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class PaimonCrossPartitionOverwriteScopeTest {
  @Test
  public void partitionsMatchScope() {
    Map<String, String> scope = Collections.singletonMap("dt", "p1");
    Map<String, String> inside = Collections.singletonMap("dt", "p1");
    Map<String, String> outside = Collections.singletonMap("dt", "p2");
    assertTrue(PaimonCrossPartitionOverwriteScope.partitionsMatchScope(inside, scope));
    assertFalse(PaimonCrossPartitionOverwriteScope.partitionsMatchScope(outside, scope));
    Map<String, String> multiScope = new HashMap<>();
    multiScope.put("dt", "2024-01-01");
    multiScope.put("hh", "1");
    Map<String, String> multiInside = new HashMap<>(multiScope);
    assertTrue(
        PaimonCrossPartitionOverwriteScope.partitionsMatchScope(multiInside, multiScope));
  }

  @Test
  public void emptyStaticScopeNeverMatches() {
    assertFalse(PaimonCrossPartitionOverwriteScope.partitionsMatchScope(
        Collections.singletonMap("dt", "p1"), Collections.emptyMap()));
    assertFalse(PaimonCrossPartitionOverwriteScope.partitionsMatchScope(
        Collections.singletonMap("dt", "p1"), null));
  }
}
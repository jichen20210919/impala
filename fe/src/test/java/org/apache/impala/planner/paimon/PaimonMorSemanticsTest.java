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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;

import org.apache.impala.planner.paimon.PaimonMorSemantics.PredicateStage;
import org.apache.impala.planner.paimon.PaimonMorSemantics.Version;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;

/** Row kinds, dedup fold, L0 grouping, and post-merge predicate placement. */
public class PaimonMorSemanticsTest {
  @Test
  public void testRowKindBytes() {
    assertEquals(0, PaimonMorSemantics.KIND_INSERT);
    assertEquals(1, PaimonMorSemantics.KIND_UPDATE_BEFORE);
    assertEquals(2, PaimonMorSemantics.KIND_UPDATE_AFTER);
    assertEquals(3, PaimonMorSemantics.KIND_DELETE);
  }

  @Test
  public void testDedupKeepsNewestValue() {
    assertEquals("b", PaimonMorSemantics.foldDedup(Arrays.asList(
        new Version(1L, PaimonMorSemantics.KIND_INSERT, "a"),
        new Version(2L, PaimonMorSemantics.KIND_INSERT, "b"))));
  }

  @Test
  public void testDedupFinalDeleteEmitsNothing() {
    assertNull(PaimonMorSemantics.foldDedup(Arrays.asList(
        new Version(1L, PaimonMorSemantics.KIND_INSERT, "a"),
        new Version(2L, PaimonMorSemantics.KIND_DELETE, null))));
  }

  @Test
  public void testSameSequenceDeleteWins() {
    assertNull(PaimonMorSemantics.foldDedup(Arrays.asList(
        new Version(5L, PaimonMorSemantics.KIND_UPDATE_AFTER, "a"),
        new Version(5L, PaimonMorSemantics.KIND_DELETE, null))));
  }

  @Test
  public void testEmptyKeyEmitsNothing() {
    assertNull(PaimonMorSemantics.foldDedup(Collections.emptyList()));
  }

  @Test
  public void testPredicatesStayPostMerge() {
    assertEquals(PredicateStage.POST_MERGE,
        PaimonMorSemantics.predicateStage(true, false));
    assertEquals(PredicateStage.POST_MERGE,
        PaimonMorSemantics.predicateStage(false, false));
    assertEquals(PredicateStage.POST_MERGE,
        PaimonMorSemantics.predicateStage(false, true));
  }

  @Test
  public void testLevelZeroIsNotConcatenated() {
    assertEquals(2, PaimonMorSemantics.runCount(Arrays.asList(0, 0)));
    assertFalse(PaimonMorSemantics.concatenatesLevel(0));
  }
}

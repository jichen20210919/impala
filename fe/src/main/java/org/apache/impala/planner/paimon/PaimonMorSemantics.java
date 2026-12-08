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

import org.apache.paimon.types.RowKind;

import java.util.List;

/**
 * Planning-time MOR invariants checked before any scan node exists.
 * Ordered runs stay one file each. Residuals wait until the logical row.
 * Dedup folds older to newer and drops a final delete.
 */
public final class PaimonMorSemantics {
  /** Paimon {@link RowKind#INSERT} byte. */
  public static final byte KIND_INSERT = RowKind.INSERT.toByteValue();
  /** Paimon {@link RowKind#UPDATE_BEFORE} byte. */
  public static final byte KIND_UPDATE_BEFORE = RowKind.UPDATE_BEFORE.toByteValue();
  /** Paimon {@link RowKind#UPDATE_AFTER} byte. */
  public static final byte KIND_UPDATE_AFTER = RowKind.UPDATE_AFTER.toByteValue();
  /** Paimon {@link RowKind#DELETE} byte. */
  public static final byte KIND_DELETE = RowKind.DELETE.toByteValue();

  private PaimonMorSemantics() {}

  /**
   * One physical file is one ordered run. Level 0 files overlap, so they
   * are never concatenated into a pseudo-run.
   */
  public static int runCount(List<Integer> levels) {
    return levels == null ? 0 : levels.size();
  }

  /**
   * Always false, including level 0. Non-overlapping section concat is a
   * later optimization and must not treat L0 as one run.
   */
  public static boolean concatenatesLevel(int level) {
    // Level 0 overlaps. Higher levels stay separate until a later concat.
    return level < 0;
  }

  /** Where a residual or runtime filter is applied for direct MOR. */
  public enum PredicateStage {
    /** Final logical row, after dedup. Never inside an overlapping run. */
    POST_MERGE
  }

  /**
   * Key-only predicates stay post-merge in this milestone. Pushing them
   * into runs is a later optimization, not the M1 contract.
   */
  public static PredicateStage predicateStage(boolean keyOnly,
      boolean runtimeFilter) {
    return PredicateStage.POST_MERGE;
  }

  /** One version of a primary key, already in comparator order. */
  public static final class Version {
    public final long sequence;
    public final byte kind;
    public final String value;

    public Version(long sequence, byte kind, String value) {
      this.sequence = sequence;
      this.kind = kind;
      this.value = value;
    }
  }

  /**
   * Dedup fold. {@code ordered} is one key, sorted by sequence ascending
   * then value-kind ascending. A final delete emits nothing.
   */
  public static String foldDedup(List<Version> ordered) {
    if (ordered == null || ordered.isEmpty()) return null;
    Version last = ordered.get(ordered.size() - 1);
    if (last.kind == KIND_DELETE) return null;
    return last.value;
  }
}

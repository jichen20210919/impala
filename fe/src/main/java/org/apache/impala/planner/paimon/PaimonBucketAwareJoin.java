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

import org.apache.impala.analysis.BinaryPredicate;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.SlotRef;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Prototype eligibility check for a Paimon bucket-aware hash join. When both
 * sides are fixed-bucket FileStore tables with the same bucket count and the
 * equi-join keys cover every bucket key on both sides, the scans could be
 * co-scheduled by bucket and skip the exchange. This class only reports
 * eligibility; {@link org.apache.impala.planner.DistributedPlanner} does not
 * yet change the fragment distribution.
 */
public final class PaimonBucketAwareJoin {
  private PaimonBucketAwareJoin() {}

  /** Returns a short reason when the join is eligible, otherwise null. */
  public static String eligibilityReason(FeTable left, FeTable right,
      List<Expr> eqJoinConjuncts) {
    if (eqJoinConjuncts == null || eqJoinConjuncts.isEmpty()) return null;
    FileStoreTable leftFs = asFixedBucket(left);
    FileStoreTable rightFs = asFixedBucket(right);
    if (leftFs == null || rightFs == null) return null;
    int leftBuckets = leftFs.coreOptions().bucket();
    int rightBuckets = rightFs.coreOptions().bucket();
    if (leftBuckets <= 0 || leftBuckets != rightBuckets) return null;
    List<String> leftKeys = PaimonWriteUtil.getBucketKeys(leftFs);
    List<String> rightKeys = PaimonWriteUtil.getBucketKeys(rightFs);
    if (leftKeys.isEmpty() || rightKeys.isEmpty()) return null;
    if (leftKeys.size() != rightKeys.size()) return null;
    Set<String> coveredLeft = new HashSet<>();
    Set<String> coveredRight = new HashSet<>();
    for (Expr e : eqJoinConjuncts) {
      if (!(e instanceof BinaryPredicate)) continue;
      BinaryPredicate bp = (BinaryPredicate) e;
      if (bp.getOp() != BinaryPredicate.Operator.EQ) continue;
      SlotRef l = bp.getChild(0).unwrapSlotRef(false);
      SlotRef r = bp.getChild(1).unwrapSlotRef(false);
      if (l == null || r == null) continue;
      String ln = columnName(l);
      String rn = columnName(r);
      if (ln == null || rn == null) continue;
      // Either orientation of the equality.
      if (containsIgnoreCase(leftKeys, ln) && containsIgnoreCase(rightKeys, rn)) {
        coveredLeft.add(ln.toLowerCase(Locale.ROOT));
        coveredRight.add(rn.toLowerCase(Locale.ROOT));
      } else if (containsIgnoreCase(leftKeys, rn)
          && containsIgnoreCase(rightKeys, ln)) {
        coveredLeft.add(rn.toLowerCase(Locale.ROOT));
        coveredRight.add(ln.toLowerCase(Locale.ROOT));
      }
    }
    if (coveredLeft.size() != leftKeys.size()
        || coveredRight.size() != rightKeys.size()) {
      return null;
    }
    return String.format(
        "paimon bucket-aware join eligible: %d buckets, keys %s",
        leftBuckets, leftKeys);
  }

  private static FileStoreTable asFixedBucket(FeTable table) {
    if (!(table instanceof FePaimonTable)) return null;
    FileStoreTable fs = PaimonWriteUtil.getFileStoreTable((FePaimonTable) table);
    if (fs == null || fs.bucketMode() != BucketMode.HASH_FIXED) return null;
    return fs;
  }

  private static boolean containsIgnoreCase(List<String> keys, String name) {
    for (String k : keys) {
      if (k.equalsIgnoreCase(name)) return true;
    }
    return false;
  }

  private static String columnName(SlotRef ref) {
    if (ref.getDesc() != null && ref.getDesc().getColumn() != null) {
      return ref.getDesc().getColumn().getName();
    }
    List<String> path = ref.getResolvedPath() != null
        ? ref.getResolvedPath().getRawPath() : null;
    if (path == null || path.isEmpty()) return null;
    return path.get(path.size() - 1);
  }

  /** Test helper: returns the bucket keys that must be covered by the join. */
  public static List<String> requiredBucketKeys(FeTable table) {
    FileStoreTable fs = asFixedBucket(table);
    return fs == null ? new ArrayList<>()
        : new ArrayList<>(PaimonWriteUtil.getBucketKeys(fs));
  }
}

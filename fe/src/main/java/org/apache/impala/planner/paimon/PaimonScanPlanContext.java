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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import org.apache.impala.analysis.Expr;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Shared Paimon snapshot/split plan consumed by eligibility, existing JNI /
 * paimon-cpp readers, and later NATIVE_HDFS conversion. Split discovery must run
 * once through this context so every backend sees the same ReadBuilder plan.
 */
public final class PaimonScanPlanContext {
  private final ReadBuilder readBuilder_;
  private final List<Split> splits_;
  private final List<PaimonSplit> paimonSplits_;
  private final PaimonJniReadFilter readFilter_;
  private final List<Expr> residualConjuncts_;
  private final boolean limitPushed_;
  private final long pushedLimit_;

  private PaimonScanPlanContext(ReadBuilder readBuilder, List<Split> splits,
      PaimonJniReadFilter readFilter, List<Expr> residualConjuncts, boolean limitPushed,
      long pushedLimit) {
    readBuilder_ = readBuilder;
    splits_ = splits == null ? Collections.emptyList() : ImmutableList.copyOf(splits);
    paimonSplits_ = splits_.stream().map(PaimonSplit::new).collect(Collectors.toList());
    readFilter_ = readFilter == null ? PaimonJniReadFilter.empty() : readFilter;
    residualConjuncts_ = residualConjuncts == null ?
        Collections.emptyList() :
        ImmutableList.copyOf(residualConjuncts);
    limitPushed_ = limitPushed;
    pushedLimit_ = pushedLimit;
  }

  /**
   * Plans splits with the same ReadBuilder contract used by
   * {@code PaimonScanNode}: apply read filters, optional TopN, else optional limit.
   */
  public static PaimonScanPlanContext plan(Table table, PaimonJniReadFilter readFilter,
      List<Expr> residualConjuncts, TopN topN, long limit, boolean canPushLimit) {
    return plan(table, readFilter, residualConjuncts, topN, limit, canPushLimit, null);
  }

  /**
   * Like {@link #plan(Table, PaimonJniReadFilter, List, TopN, long, boolean)}, but if
   * 'dataFileNames' is not null only the data files with these names are scanned. Used
   * by OPTIMIZE TABLE to read exactly the files it rewrites.
   */
  public static PaimonScanPlanContext plan(Table table, PaimonJniReadFilter readFilter,
      List<Expr> residualConjuncts, TopN topN, long limit, boolean canPushLimit,
      Set<String> dataFileNames) {
    Preconditions.checkNotNull(table);
    PaimonJniReadFilter filters =
        readFilter == null ? PaimonJniReadFilter.empty() : readFilter;
    ReadBuilder readBuilder = table.newReadBuilder();
    filters.applyTo(table, readBuilder);
    boolean limitPushed = false;
    long pushedLimit = -1;
    if (topN != null) {
      readBuilder.withTopN(topN);
    } else if (canPushLimit && limit >= 0 && limit <= Integer.MAX_VALUE) {
      readBuilder.withLimit((int) limit);
      limitPushed = true;
      pushedLimit = limit;
    }
    List<Split> splits = readBuilder.newScan().plan().splits();
    if (dataFileNames != null) splits = filterSplitsByFileName(splits, dataFileNames);
    return new PaimonScanPlanContext(
        readBuilder, splits, filters, residualConjuncts, limitPushed, pushedLimit);
  }

  /**
   * Keeps only the data files named in 'dataFileNames' and drops the splits that have
   * none of them.
   */
  private static List<Split> filterSplitsByFileName(List<Split> splits,
      Set<String> dataFileNames) {
    List<Split> result = new ArrayList<>();
    for (Split split : splits) {
      Preconditions.checkState(split instanceof DataSplit,
          "Only data splits can be restricted to data files");
      Optional<DataSplit> filtered =
          ((DataSplit) split).filterDataFile(f -> dataFileNames.contains(f.fileName()));
      if (filtered.isPresent()) result.add(filtered.get());
    }
    return result;
  }

  /**
   * Wraps already-planned search/TVF splits without re-running ReadBuilder planning.
   */
  public static PaimonScanPlanContext fromPlannedSplits(List<Split> splits,
      PaimonJniReadFilter readFilter, List<Expr> residualConjuncts) {
    return new PaimonScanPlanContext(/* readBuilder */ null, splits, readFilter,
        residualConjuncts, /* limitPushed */ false, /* pushedLimit */ -1);
  }

  public ReadBuilder getReadBuilder() { return readBuilder_; }

  public List<Split> getSplits() { return splits_; }

  public List<PaimonSplit> getPaimonSplits() { return paimonSplits_; }

  public PaimonJniReadFilter getReadFilter() { return readFilter_; }

  public List<Expr> getResidualConjuncts() { return residualConjuncts_; }

  public boolean isLimitPushed() { return limitPushed_; }

  public long getPushedLimit() { return pushedLimit_; }

  public int getSplitCount() { return splits_.size(); }
}

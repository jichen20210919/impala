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

package org.apache.impala.planner;

import com.google.common.base.Preconditions;

import org.apache.commons.lang3.SerializationUtils;
import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.TupleId;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.TPlanNode;
import org.apache.impala.thrift.TPlanNodeType;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

/**
 * Leaf plan node that streams {@code IndexBootstrap} KEY_PART records for
 * cross-partition KEY_DYNAMIC inserts. Phase 2: JNI reads the global index on
 * the backend; until then the exec node returns zero rows.
 */
public class PaimonIndexBootstrapScanNode extends PlanNode {
  private final FePaimonTable table_;
  private final byte[] jniTblObj_;

  public PaimonIndexBootstrapScanNode(
      PlanNodeId id, TupleId tupleId, FePaimonTable table) {
    super(id, tupleId.asList(), "PAIMON INDEX BOOTSTRAP");
    table_ = Preconditions.checkNotNull(table);
    Table apiTable = table.getPaimonApiTable();
    Preconditions.checkState(apiTable instanceof FileStoreTable);
    jniTblObj_ = SerializationUtils.serialize(apiTable);
  }

  @Override
  public void init(Analyzer analyzer) throws ImpalaException {
    Preconditions.checkState(conjuncts_.isEmpty());
    for (TupleId id : tupleIds_) {
      analyzer.getTupleDesc(id).setIsMaterialized(true);
    }
    computeMemLayout(analyzer);
    computeStats(analyzer);
    createDefaultSmap(analyzer);
  }

  @Override
  public void computeStats(Analyzer analyzer) {
    avgRowSize_ = 0;
    cardinality_ = 0;
    numInstances_ = Math.max(1, numNodes_);
  }

  @Override
  public void computeProcessingCost(TQueryOptions queryOptions) {
    processingCost_ = ProcessingCost.zero();
  }

  @Override
  public void computeNodeResourceProfile(TQueryOptions queryOptions) {
    nodeResourceProfile_ = ResourceProfile.noReservation(0);
  }

  @Override
  protected void toThrift(TPlanNode msg) {
    // Phase 2: dedicated BE node streams IndexBootstrap rows. Until then serialize as
    // EMPTY_SET (zero bootstrap rows) while preserving EXPLAIN identity above.
    msg.node_type = TPlanNodeType.EMPTY_SET_NODE;
  }

  @Override
  protected String getNodeExplainString(String prefix, String detailPrefix,
      TExplainLevel detailLevel) {
    return String.format("%s%s:%s [%s]\n", prefix, id_.toString(), displayName_,
        table_.getFullName());
  }
}
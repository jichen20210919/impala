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

import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.PlannerTestBase;
import org.apache.impala.service.Frontend.PlanCtx;
import org.apache.impala.testutil.TestUtils;
import org.apache.impala.thrift.TExecRequest;
import org.apache.impala.thrift.TPaimonCrossPartitionInsertMode;
import org.apache.impala.thrift.TPaimonTableSink;
import org.apache.impala.thrift.TPlanFragment;
import org.apache.impala.thrift.TQueryCtx;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.paimon.CoreOptions;
import org.junit.Assert;
import org.junit.Test;

/** Ensures dynamic partition INSERT OVERWRITE reaches executors with correct thrift. */
public class PaimonDynamicOverwriteThriftTest extends PlannerTestBase {
  @Test
  public void dynamicPartitionOverwriteSetsSinkFlags() throws ImpalaException {
    String db = "functional_parquet";
    TQueryCtx queryCtx = TestUtils.createQueryContext(db, System.getProperty("user.name"));
    queryCtx.client_request.setStmt(
        "insert overwrite " + db + ".paimon_partitioned partition (userid) "
        + "select movieid, rating, `timestamp`, userid from " + db
        + ".paimon_non_partitioned");
    TExecRequest request = frontend_.createExecRequest(new PlanCtx(queryCtx));
    Assert.assertTrue(request.isSetQuery_exec_request());
    boolean found = false;
    for (var execInfo : request.query_exec_request.plan_exec_info) {
      for (TPlanFragment fragment : execInfo.fragments) {
        if (fragment.output_sink == null || fragment.output_sink.table_sink == null) continue;
        if (!fragment.output_sink.table_sink.isSetPaimon_table_sink()) continue;
        TPaimonTableSink sink = fragment.output_sink.table_sink.paimon_table_sink;
        if (!sink.isIs_overwrite()) continue;
        found = true;
        Assert.assertTrue(sink.isSetDynamic_partition_overwrite());
        Assert.assertTrue(sink.isDynamic_partition_overwrite());
        Assert.assertEquals("true", sink.write_options.get(
            CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key()));
      }
    }
    Assert.assertTrue(found);
  }

  @Test
  public void crossPartitionDynamicOverwriteSetsSinkFlags() throws ImpalaException {
    String db = "functional_parquet";
    TQueryCtx queryCtx = TestUtils.createQueryContext(db, System.getProperty("user.name"));
    TQueryOptions options = new TQueryOptions();
    options.setPaimon_cross_partition_insert_mode(TPaimonCrossPartitionInsertMode.SINGLE);
    queryCtx.client_request.setQuery_options(options);
    queryCtx.client_request.setStmt(
        "insert overwrite " + db + ".paimon_key_dynamic_cp partition (dt) "
            + "select id, name, dt from " + db + ".paimon_key_dynamic_cp");
    TExecRequest request = frontend_.createExecRequest(new PlanCtx(queryCtx));
    TPaimonTableSink sink = findOverwritePaimonSink(request);
    Assert.assertTrue(sink.isSetDynamic_partition_overwrite());
    Assert.assertTrue(sink.isDynamic_partition_overwrite());
    Assert.assertEquals("true", sink.write_options.get(
        CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key()));
  }

  @Test
  public void crossPartitionStaticOverwriteSetsStaticPartitionMap() throws ImpalaException {
    String db = "functional_parquet";
    TQueryCtx queryCtx = TestUtils.createQueryContext(db, System.getProperty("user.name"));
    TQueryOptions options = new TQueryOptions();
    options.setPaimon_cross_partition_insert_mode(TPaimonCrossPartitionInsertMode.SINGLE);
    queryCtx.client_request.setQuery_options(options);
    queryCtx.client_request.setStmt(
        "insert overwrite " + db + ".paimon_key_dynamic_cp partition (dt='2024-01-01') "
            + "select id, name from " + db + ".paimon_key_dynamic_cp");
    TExecRequest request = frontend_.createExecRequest(new PlanCtx(queryCtx));
    TPaimonTableSink sink = findOverwritePaimonSink(request);
    Assert.assertTrue(sink.isSetDynamic_partition_overwrite());
    Assert.assertFalse(sink.isDynamic_partition_overwrite());
    Assert.assertEquals("2024-01-01", sink.getWriter_static_overwrite_partition().get("dt"));
  }

  @Test
  public void crossPartitionWholeOverwriteClearsDynamicMarker() throws ImpalaException {
    String db = "functional_parquet";
    TQueryCtx queryCtx = TestUtils.createQueryContext(db, System.getProperty("user.name"));
    TQueryOptions options = new TQueryOptions();
    options.setPaimon_cross_partition_insert_mode(TPaimonCrossPartitionInsertMode.SINGLE);
    queryCtx.client_request.setQuery_options(options);
    queryCtx.client_request.setStmt(
        "insert overwrite " + db + ".paimon_key_dynamic_cp "
            + "select id, name, dt from " + db + ".paimon_key_dynamic_cp");
    TExecRequest request = frontend_.createExecRequest(new PlanCtx(queryCtx));
    TPaimonTableSink sink = findOverwritePaimonSink(request);
    Assert.assertTrue(sink.isIs_overwrite());
    Assert.assertTrue(sink.isSetDynamic_partition_overwrite());
    Assert.assertFalse(sink.isDynamic_partition_overwrite());
    Assert.assertTrue(sink.isSetWriter_static_overwrite_partition());
    Assert.assertTrue(sink.getWriter_static_overwrite_partition().isEmpty());
  }

  private static TPaimonTableSink findOverwritePaimonSink(TExecRequest request) {
    Assert.assertTrue(request.isSetQuery_exec_request());
    TPaimonTableSink found = null;
    for (var execInfo : request.query_exec_request.plan_exec_info) {
      for (TPlanFragment fragment : execInfo.fragments) {
        if (fragment.output_sink == null || fragment.output_sink.table_sink == null) continue;
        if (!fragment.output_sink.table_sink.isSetPaimon_table_sink()) continue;
        TPaimonTableSink sink = fragment.output_sink.table_sink.paimon_table_sink;
        if (!sink.isIs_overwrite()) continue;
        found = sink;
      }
    }
    Assert.assertNotNull(found);
    return found;
  }
}
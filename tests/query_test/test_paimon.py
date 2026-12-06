# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import pytest
import re

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf
from tests.common.test_dimensions import (
    add_exec_option_dimension,
    add_mandatory_exec_option,
)
from tests.util.cancel_util import cancel_query_and_validate_state

@SkipIf.not_hdfs
class TestCreatingPaimonTable(ImpalaTestSuite):

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestCreatingPaimonTable, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_ddl(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-ddl', vector, unique_database)

  def test_paimon_show_stats(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-show-stats', vector, unique_database)

  def test_paimon_show_file_stats(self):
    tables = ["paimon_non_partitioned", "paimon_partitioned"]
    for table in tables:
      result = self.client.execute("show files in functional_parquet." + table)
      assert len(result.data) == 5, "Expected 5 files"

  def test_create_paimon_ddl_negative(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-ddl-negative',
                       vector, unique_database)

  def test_paimon_negative(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-negative',
                       vector, unique_database)

  def test_paimon_insert(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-insert', vector, unique_database)

  def test_paimon_insert_negative(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-insert-negative', vector, unique_database)

  def test_paimon_insert_native(self, vector, unique_database):
    """PINAT-*: force PAIMON_WRITE_TYPE=NATIVE feature matrix."""
    self.run_test_case('QueryTest/paimon-insert-native', vector, unique_database)

  def test_paimon_insert_native_negative(self, vector, unique_database):
    """PINATNEG-*: NATIVE mustRejectNative reason codes."""
    self.run_test_case(
        'QueryTest/paimon-insert-native-negative', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonNativeHdfs(ImpalaTestSuite):
  """PAIMON_SCAN_TYPE=NATIVE_HDFS: Impala Parquet/ORC readers + optional DV filter."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonNativeHdfs, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_native_hdfs(self, vector):
    self.run_test_case('QueryTest/paimon-native-hdfs', vector)


@SkipIf.not_hdfs
class TestPaimonDifferentialHarness(ImpalaTestSuite):
  """JNI is the oracle; native modes must match results and plans.

  Asserts EXPLAIN node names so a native-targeted case cannot silently pass via
  JNI. Eligible MOR must plan SCAN PAIMON MOR under NATIVE_MOR and AUTO.
  """

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonDifferentialHarness, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _query_rows(self, sql, scan_type):
    opts = {'paimon_scan_type': scan_type}
    result = self.execute_query(sql, opts)
    return sorted(result.data)

  def _explain(self, sql, scan_type):
    opts = {'paimon_scan_type': scan_type}
    return self.execute_query_expect_success(
        self.client, 'explain ' + sql, opts).data

  def test_differential_raw_hdfs_vs_jni(self, vector):
    sql = ('select count(*), sum(cast(userid as bigint)) '
           'from functional_parquet.paimon_partitioned')
    jni = self._query_rows(sql, 'jni')
    hdfs = self._query_rows(sql, 'native_hdfs')
    assert jni == hdfs
    explain = '\n'.join(self._explain(sql, 'native_hdfs'))
    assert 'SCAN HDFS' in explain
    assert 'SCAN PAIMON' not in explain

  def test_differential_dv_hdfs_vs_jni(self, vector):
    sql = 'select count(*), sum(id) from functional_parquet.paimon_append_dv'
    jni = self._query_rows(sql, 'jni')
    hdfs = self._query_rows(sql, 'native_hdfs')
    assert jni == hdfs
    explain = '\n'.join(self._explain(sql, 'native_hdfs'))
    assert 'SCAN HDFS' in explain
    assert 'PAIMON DELETE' in explain

  def test_native_hdfs_required_rejects_mor(self, vector):
    """Native-required: MOR must fail closed, not fall back."""
    sql = 'select count(*) from functional_parquet.paimon_pk_mor'
    try:
      self.execute_query(sql, {'paimon_scan_type': 'native_hdfs'})
      assert False, 'expected AnalysisException for MOR under NATIVE_HDFS'
    except Exception as e:
      assert 'not-raw-convertible' in str(e)

  def test_differential_mor_native_vs_jni(self, vector):
    sql = ('select id, name, amount, part from functional_parquet.paimon_pk_mor '
           'order by id, part')
    jni = self._query_rows(sql, 'jni')
    native = self._query_rows(sql, 'native_mor')
    assert jni == native
    explain = '\n'.join(self._explain(sql, 'native_mor'))
    assert 'SCAN PAIMON MOR' in explain

  def test_differential_mor_auto_vs_jni(self, vector):
    sql = ('select id, name, amount, part from functional_parquet.paimon_pk_mor '
           'order by id, part')
    jni = self._query_rows(sql, 'jni')
    auto = self._query_rows(sql, 'auto')
    assert jni == auto
    explain = '\n'.join(self._explain(sql, 'auto'))
    assert 'SCAN PAIMON MOR' in explain
    assert 'SCAN HDFS' not in explain

  def test_differential_mor_orc_native_vs_jni(self, vector):
    sql = ('select f_id, f_name, f_amount '
           'from functional_parquet.paimon_compat_w210_t3_pk_mor_orc '
           'order by f_id')
    jni = self._query_rows(sql, 'jni')
    native = self._query_rows(sql, 'native_mor')
    assert jni == native
    explain = '\n'.join(self._explain(sql, 'native_mor'))
    assert 'SCAN PAIMON MOR' in explain

  def test_differential_mor_parquet_compat_vs_jni(self, vector):
    sql = ('select f_id, f_name, f_amount '
           'from functional_parquet.paimon_compat_w210_t3_pk_mor_parquet '
           'order by f_id')
    jni = self._query_rows(sql, 'jni')
    native = self._query_rows(sql, 'native_mor')
    assert jni == native
    explain = '\n'.join(self._explain(sql, 'native_mor'))
    assert 'SCAN PAIMON MOR' in explain

  def test_differential_mor_partition_predicate(self, vector):
    """Partitioned dedup MOR: predicate + projection parity vs JNI."""
    sql = ('select id, name, part from functional_parquet.paimon_pk_mor '
           'where part = 0 order by id')
    jni = self._query_rows(sql, 'jni')
    native = self._query_rows(sql, 'native_mor')
    assert jni == native
    assert len(native) >= 1
    explain = '\n'.join(self._explain(sql, 'native_mor'))
    assert 'SCAN PAIMON MOR' in explain

  def test_differential_mor_value_predicate_after_merge(self, vector):
    """Value predicates must apply after merge, not inside overlapping runs.

    Uses partial-update so Impala-written upserts stay NATIVE_MOR-eligible even
    when splits are raw-convertible (dedup would reject all-raw).
    """
    tbl = 'functional_parquet.paimon_mor_pred_diff'
    self.execute_query('drop table if exists %s purge' % tbl)
    self.execute_query(
        "create table %s (id int, amount bigint, primary key(id)) "
        "stored as paimon tblproperties ('bucket'='1', "
        "'merge-engine'='partial-update')" % tbl)
    self.execute_query("insert into %s values (1, 10)" % tbl)
    self.execute_query("insert into %s values (1, 20)" % tbl)
    try:
      # Stale amount=10 must not survive once merged to 20.
      sql = ('select id, amount from %s where amount = 10 order by id' % tbl)
      jni = self._query_rows(sql, 'jni')
      native = self._query_rows(sql, 'native_mor')
      assert jni == native
      assert jni == []
      explain = '\n'.join(self._explain(sql, 'native_mor'))
      assert 'SCAN PAIMON MOR' in explain
      assert 'predicates (after merge):' in explain
      # Narrow projection: PK forced for merge even when not selected.
      sql2 = ('select amount from %s order by amount' % tbl)
      jni2 = self._query_rows(sql2, 'jni')
      native2 = self._query_rows(sql2, 'native_mor')
      assert jni2 == native2
      assert native2 == ['20']
    finally:
      self.execute_query('drop table if exists %s purge' % tbl)

  def test_differential_mor_aggregation_vs_jni(self, vector):
    """Aggregation merge-engine (sum BIGINT) parity vs JNI."""
    sql = ('select id, amount from functional_parquet.paimon_aggregation_pk '
           'order by id')
    jni = self._query_rows(sql, 'jni')
    native = self._query_rows(sql, 'native_mor')
    assert jni == native
    assert len(native) == 2
    explain = '\n'.join(self._explain(sql, 'native_mor'))
    assert 'SCAN PAIMON MOR' in explain
    assert 'merge engine: aggregation' in explain

  def test_differential_mor_partial_update_vs_jni(self, vector):
    """Partial-update (NULL does not overwrite) parity vs JNI."""
    tbl = 'functional_parquet.paimon_partial_upd_diff'
    self.execute_query('drop table if exists %s purge' % tbl)
    self.execute_query(
        "create table %s (id int, name string, note string, primary key(id)) "
        "stored as paimon tblproperties ('bucket'='1', "
        "'merge-engine'='partial-update')" % tbl)
    self.execute_query("insert into %s values (1, 'a', 'n1')" % tbl)
    self.execute_query(
        "insert into %s values (1, cast(null as string), 'n2')" % tbl)
    try:
      sql = 'select id, name, note from %s order by id' % tbl
      jni = self._query_rows(sql, 'jni')
      native = self._query_rows(sql, 'native_mor')
      assert jni == native
      assert len(native) == 1
      explain = '\n'.join(self._explain(sql, 'native_mor'))
      assert 'SCAN PAIMON MOR' in explain
      assert 'merge engine: partial-update' in explain
    finally:
      self.execute_query('drop table if exists %s purge' % tbl)

  def test_differential_mor_sequence_group_vs_jni(self, vector):
    """Partial-update sequence-group parity vs JNI under NATIVE_MOR."""
    tbl = 'functional_parquet.paimon_seq_group_diff'
    self.execute_query('drop table if exists %s purge' % tbl)
    self.execute_query(
        "create table %s (id int, v string, sg int, primary key(id)) "
        "stored as paimon tblproperties ('bucket'='1', "
        "'merge-engine'='partial-update', "
        "'fields.sg.sequence-group'='v')" % tbl)
    self.execute_query("insert into %s values (1, 'a', 1)" % tbl)
    self.execute_query("insert into %s values (1, 'b', 2)" % tbl)
    self.execute_query("insert into %s values (1, 'old', 0)" % tbl)
    try:
      sql = 'select id, v, sg from %s order by id' % tbl
      jni = self._query_rows(sql, 'jni')
      native = self._query_rows(sql, 'native_mor')
      assert jni == native
      explain = '\n'.join(self._explain(sql, 'native_mor'))
      assert 'SCAN PAIMON MOR' in explain
      assert 'merge engine: partial-update' in explain
    finally:
      self.execute_query('drop table if exists %s purge' % tbl)

  def test_differential_mor_first_row_vs_jni(self, vector):
    """First-row merge-engine plans NATIVE_MOR; parity vs JNI.

    Impala first-row writes currently often yield 0 readable rows (known write
    visibility gap). Still require a MOR plan and result parity with JNI.
    """
    tbl = 'functional_parquet.paimon_first_row_diff'
    self.execute_query('drop table if exists %s purge' % tbl)
    # deletion-vectors must be off for first-row tables in Paimon 2.1.
    self.execute_query(
        "create table %s (id int, name string, primary key(id)) "
        "stored as paimon tblproperties ('bucket'='1', "
        "'merge-engine'='first-row', 'deletion-vectors.enabled'='false', "
        "'ignore-delete'='true')" % tbl)
    self.execute_query("insert into %s values (1, 'old')" % tbl)
    self.execute_query("insert into %s values (1, 'new')" % tbl)
    try:
      sql = 'select id, name from %s order by id' % tbl
      jni = self._query_rows(sql, 'jni')
      native = self._query_rows(sql, 'native_mor')
      assert jni == native
      explain = '\n'.join(self._explain(sql, 'native_mor'))
      assert 'SCAN PAIMON MOR' in explain
      assert 'merge engine: first-row' in explain
    finally:
      self.execute_query('drop table if exists %s purge' % tbl)


@SkipIf.not_hdfs
class TestPaimonScan(ImpalaTestSuite):
  """Reads paimon tables with both the native paimon-cpp scanner and the JNI scanner."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonScan, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')
    add_exec_option_dimension(cls, 'paimon_scan_type', ['jni', 'native'])

  def test_paimon_query(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-query', vector, unique_database)

  def test_paimon_predicate_push_down(self, vector):
    self.run_test_case('QueryTest/paimon-predicate-push-down', vector)

  def test_paimon_scan_profile(self, vector):
    """Native and JNI scans report their own reader counters. IoMgr and paimon-cpp
    counters are native-only."""
    result = self.execute_query("select * from functional_parquet.paimon_partitioned",
        vector.get_value('exec_option'))
    profile = result.runtime_profile
    native_counters = ["PaimonNativeCreateReaderTime", "PaimonNativeReadTime",
        "PaimonNativeSplits", "PaimonNativeBatchesRead", "TotalRawHdfsReadTime",
        "BytesReadLocal", "Paimon Reader Metrics", "parquet.read.rows"]
    jni_counters = ["PaimonJniCreateReaderTime", "PaimonJniReadTime",
        "PaimonJniSplits", "PaimonJniBatchesRead", "PaimonJniRows",
        "PaimonJniPeakOffHeapBytes"]
    if vector.get_exec_option('paimon_scan_type') == 'native':
      for counter in native_counters:
        assert counter in profile, counter
      for counter in jni_counters:
        assert counter not in profile, counter
      assert re.search(r"- BytesRead: [1-9]", profile)
    else:
      for counter in native_counters:
        assert counter not in profile, counter
      for counter in jni_counters:
        assert counter in profile, counter
      assert (re.search(r"- PaimonJniSplits: [1-9]", profile)
          or re.search(r"- PaimonJniRows: [1-9]", profile))

  def test_paimon_incremental(self, vector, unique_database):
    """FOR SYSTEM_VERSION BETWEEN queries reading the changes between two snapshots.
    They always use the JNI scanner."""
    self.run_test_case('QueryTest/paimon-incremental', vector, unique_database)

  def test_paimon_complex_types(self, vector):
    """STRUCT, ARRAY and MAP columns, nested fields and unnesting."""
    self.run_test_case('QueryTest/paimon-complex-types', vector)

  def test_paimon_time_travel(self, vector):
    """FOR SYSTEM_VERSION / SYSTEM_TIME AS OF queries against older snapshots."""
    self.run_test_case('QueryTest/paimon-time-travel', vector)

  def test_paimon_metadata(self, vector):
    """Metadata tables (db.tbl.<system table>), SHOW METADATA TABLES and DESCRIBE
    HISTORY. Metadata tables are always read by the JNI scanner."""
    self.run_test_case('QueryTest/paimon-metadata', vector)

  def test_paimon_row_tracking(self, vector, unique_database):
    """row_id and sequence_number virtual columns of tables with row tracking enabled."""
    self.run_test_case('QueryTest/paimon-row-tracking', vector, unique_database)

  @pytest.mark.execute_serially
  def test_paimon_mem_limit(self, vector):
    """A scan that exceeds the memory limit fails cleanly. alltypes_paimon has a
    TIMESTAMP_LTZ column, so the scan is routed to the JNI scanner even when
    PAIMON_SCAN_TYPE=native. The JNI scanner fails when its Arrow allocator is created
    with a limit below its initial reservation."""
    exec_option = dict(vector.get_value('exec_option'))
    exec_option['mem_limit'] = '20k'
    exec_option['disable_codegen'] = True
    result = self.execute_query_expect_failure(self.client,
        "select count(*), max(string_col) from functional_parquet.alltypes_paimon",
        exec_option)
    assert "The initial reservation size must be <= the maximum allocation" \
        in str(result)
    self.impalad_test_service.wait_for_metric_value(
        "impala-server.num-fragments-in-flight", 0)

  @pytest.mark.execute_serially
  def test_paimon_cancellation(self, vector):
    """Cancels scans while the scan node is opening and while it returns rows."""
    query = ("select * from functional_parquet.paimon_partitioned p "
        "join functional_parquet.paimon_non_partitioned n on p.userid = n.userid")
    for debug_action in [None, '0:OPEN:WAIT', '0:GETNEXT:WAIT']:
      exec_option = dict(vector.get_value('exec_option'))
      if debug_action is not None: exec_option['debug_action'] = debug_action
      for cancel_delay in [0, 1]:
        cancel_query_and_validate_state(query, exec_option,
            vector.get_value('table_format'), cancel_delay)
    self.impalad_test_service.wait_for_metric_value(
        "impala-server.num-fragments-in-flight", 0)


@SkipIf.not_hdfs
class TestPaimonNativeScan(ImpalaTestSuite):
  """Same Paimon queries with PAIMON_SCAN_TYPE=NATIVE."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonNativeScan, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')
    add_mandatory_exec_option(cls, 'paimon_scan_type', 'native')

  def test_paimon_query(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-query', vector, unique_database)

  def test_paimon_predicate_push_down(self, vector):
    self.run_test_case('QueryTest/paimon-predicate-push-down', vector)


@SkipIf.not_hdfs
class TestPaimonCountStarOptimization(ImpalaTestSuite):
  """COUNT(*) optimization for native Paimon scans via CreateCountReader."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonCountStarOptimization, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_count_star_optimization(self, vector, unique_database):
    self.run_test_case(
        'QueryTest/paimon-count-star-optimization', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonLimit(ImpalaTestSuite):
  """Checks LIMIT pushdown for native and JNI Paimon scans."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonLimit, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_limit(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-limit', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonMinMax(ImpalaTestSuite):
  """Checks MIN/MAX metadata optimization for native and JNI Paimon scans."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonMinMax, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_minmax(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-minmax', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonTopN(ImpalaTestSuite):
  """Checks TopN pushdown for native and JNI Paimon scans."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonTopN, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_topn(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-topn', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonRuntimeFilters(ImpalaTestSuite):
  """Checks partition and fixed-bucket runtime-filter pruning for Paimon scans."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonRuntimeFilters, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_runtime_filters(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-runtime-filters', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonRoutingMatrix(ImpalaTestSuite):
  """Runs the routing-matrix queries (tables qm_*) with PAIMON_SCAN_TYPE=AUTO and JNI.
  Both modes are checked against the same expected rows, so the queries that AUTO
  routes to the native scanner also act as a native vs JNI comparison. Which scanner
  AUTO picks is checked by PlannerTest#testPaimonRoutingMatrixScanType."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonRoutingMatrix, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')
    add_exec_option_dimension(cls, 'paimon_scan_type', ['auto', 'jni'])

  def test_paimon_routing_matrix(self, vector):
    self.run_test_case('QueryTest/paimon-routing-matrix-query', vector)

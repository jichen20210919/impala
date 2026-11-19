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
from tests.common.test_dimensions import (add_exec_option_dimension,
    add_mandatory_exec_option)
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

  def test_paimon_update(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-update', vector, unique_database)

  def test_paimon_delete(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-delete', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonFormatCompatJni(ImpalaTestSuite):
  """Paimon writer/format compatibility matrix via JNI scan only."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonFormatCompatJni, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')
    add_mandatory_exec_option(cls, 'paimon_scan_type', 'jni')

  def test_paimon_format_compat(self, vector):
    self.run_test_case('QueryTest/paimon-format-compat', vector)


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

  def test_paimon_format_compat_native(self, vector):
    """Native paimon-cpp scan subset of the compatibility fixtures."""
    self.run_test_case('QueryTest/paimon-format-compat-native', vector)

  def test_paimon_format_compat_jni_fallback(self, vector):
    """When paimon_scan_type=jni, EXPLAIN must show the JNI reader."""
    if vector.get_exec_option('paimon_scan_type') != 'jni':
      pytest.skip("Requires paimon_scan_type=jni.")
    result = self.execute_query(
        "explain select * from functional_parquet."
        "paimon_compat_w132_t10_changelog_lookup_parquet",
        vector.get_value('exec_option'))
    profile = "\n".join(result.data)
    assert "scan type: jni" in profile.lower()

  def test_paimon_alter(self, vector, unique_database):
    """ALTER TABLE on columns and table properties. Reads data files written with the
    old schema."""
    self.run_test_case('QueryTest/paimon-alter', vector, unique_database)

  def test_paimon_rename(self, vector, unique_database):
    """ALTER TABLE RENAME TO, including reading and writing the renamed table."""
    self.run_test_case('QueryTest/paimon-rename', vector, unique_database)

  def test_paimon_truncate(self, vector, unique_database):
    """TRUNCATE TABLE, and reading and writing the truncated tables."""
    self.run_test_case('QueryTest/paimon-truncate', vector, unique_database)

  def test_paimon_drop_partition(self, vector, unique_database):
    """ALTER TABLE DROP PARTITION with full, partial and NULL partition specs."""
    self.run_test_case('QueryTest/paimon-drop-partition', vector, unique_database)

  def test_paimon_comment(self, vector, unique_database):
    """COMMENT ON TABLE/COLUMN is stored in the Paimon schema."""
    self.run_test_case('QueryTest/paimon-comment', vector, unique_database)

  def test_paimon_create_like(self, vector, unique_database):
    """CREATE TABLE LIKE from Paimon and HDFS tables, and writing the new tables."""
    self.run_test_case('QueryTest/paimon-create-like', vector, unique_database)

  def test_paimon_ctas(self, vector, unique_database):
    """CREATE TABLE AS SELECT into managed Paimon tables."""
    self.run_test_case('QueryTest/paimon-ctas', vector, unique_database)

  def test_paimon_predicate_push_down(self, vector):
    self.run_test_case('QueryTest/paimon-predicate-push-down', vector)

  def test_paimon_table_features(self, vector):
    """Primary key tables, deletion vectors and schema evolution."""
    self.run_test_case('QueryTest/paimon-table-features', vector)

  def test_paimon_scan_profile(self, vector):
    """Only the native scan reports its reader, IoMgr and paimon-cpp counters."""
    result = self.execute_query("select * from functional_parquet.paimon_partitioned",
        vector.get_value('exec_option'))
    profile = result.runtime_profile
    native_counters = ["PaimonNativeCreateReaderTime", "PaimonNativeReadTime",
        "PaimonNativeSplits", "PaimonNativeBatchesRead", "TotalRawHdfsReadTime",
        "BytesReadLocal", "Paimon Reader Metrics", "parquet.read.rows"]
    if vector.get_exec_option('paimon_scan_type') == 'native':
      for counter in native_counters:
        assert counter in profile, counter
      assert re.search(r"- BytesRead: [1-9]", profile)
    else:
      for counter in native_counters:
        assert counter not in profile, counter

  def test_paimon_incremental(self, vector, unique_database):
    """FOR SYSTEM_VERSION BETWEEN queries reading the changes between two snapshots.
    They always use the JNI scanner."""
    self.run_test_case('QueryTest/paimon-incremental', vector, unique_database)

  def test_paimon_complex_types(self, vector):
    """STRUCT, ARRAY and MAP columns, nested fields and unnesting."""
    self.run_test_case('QueryTest/paimon-complex-types', vector)


  def test_paimon_row_tracking(self, vector, unique_database):
    """row_id and sequence_number virtual columns of tables with row tracking enabled."""
    self.run_test_case('QueryTest/paimon-row-tracking', vector, unique_database)

  @pytest.mark.execute_serially
  def test_paimon_mem_limit(self, vector):
    """A scan that exceeds the memory limit fails cleanly. The native reader checks the
    limit itself, since paimon-cpp allocations never fail on it. The JNI scanner fails
    when its Arrow allocator is created with a limit below its initial reservation."""
    exec_option = dict(vector.get_value('exec_option'))
    exec_option['mem_limit'] = '20k'
    exec_option['disable_codegen'] = True
    result = self.execute_query_expect_failure(self.client,
        "select count(*), max(string_col) from functional_parquet.alltypes_paimon",
        exec_option)
    if vector.get_exec_option('paimon_scan_type') == 'native':
      assert "Memory limit exceeded: Paimon native reader exceeded memory limit" \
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

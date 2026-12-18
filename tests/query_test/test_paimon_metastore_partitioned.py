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

"""Plan 16 (phase 1): INSERT into metastore-partitioned tables uses the JNI writer."""

from __future__ import absolute_import, division, print_function

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonMetastorePartitioned(ImpalaTestSuite):
  """PI-METASTORE-PART-*: AUTO falls back to JNI and the metastore sees partitions."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonMetastorePartitioned, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _create(self, tbl):
    self.client.execute(
        "CREATE TABLE %s (id INT, name STRING) PARTITIONED BY (p STRING) "
        "STORED AS PAIMON TBLPROPERTIES ('metastore.partitioned-table'='true')" % tbl)

  def test_pi_metastore_part_insert_auto(self, unique_database):
    """PI-METASTORE-PART-INSERT: AUTO inserts rows and metastore lists the partitions."""
    tbl = '%s.msp_auto' % unique_database
    self._create(tbl)
    self.client.execute("SET PAIMON_WRITE_TYPE=AUTO")
    self.client.execute(
        "INSERT INTO %s PARTITION (p) VALUES (1, 'a', 'x'), (2, 'b', 'y'), (3, 'c', 'x')"
        % tbl)
    result = self.client.execute("SELECT id, name, p FROM %s ORDER BY id" % tbl)
    assert result.data == ['1\ta\tx', '2\tb\ty', '3\tc\tx']
    names = sorted(self.hive_client.get_partition_names(
        unique_database, 'msp_auto', -1))
    assert names == ['p=x', 'p=y'], names
    # A later INSERT of a new partition adds it; existing partitions are unchanged.
    self.client.execute("INSERT INTO %s PARTITION (p) VALUES (4, 'd', 'z')" % tbl)
    names = sorted(self.hive_client.get_partition_names(
        unique_database, 'msp_auto', -1))
    assert names == ['p=x', 'p=y', 'p=z'], names
    # The partition rows are cross-checked with INSERT OVERWRITE of one partition.
    self.client.execute(
        "INSERT OVERWRITE %s PARTITION (p='y') VALUES (5, 'e')" % tbl)
    result = self.client.execute("SELECT id FROM %s WHERE p = 'y'" % tbl)
    assert result.data == ['5']
    names = sorted(self.hive_client.get_partition_names(
        unique_database, 'msp_auto', -1))
    assert names == ['p=x', 'p=y', 'p=z'], names

  def test_pi_metastore_part_insert_native_rejected(self, unique_database):
    """PI-METASTORE-PART-NATIVE: forced NATIVE gives an actionable error."""
    tbl = '%s.msp_native' % unique_database
    self._create(tbl)
    self.client.execute("SET PAIMON_WRITE_TYPE=NATIVE")
    err = self.execute_query_expect_failure(
        self.client, "INSERT INTO %s PARTITION (p) VALUES (1, 'a', 'x')" % tbl)
    assert 'metastore-partitioned' in str(err)

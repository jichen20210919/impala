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

"""Partitioned PK (HASH_FIXED) INSERT OVERWRITE on a clone of paimon_pk_mor.

Impala CREATE cannot declare partition columns in PRIMARY KEY; these tests copy the
preloaded functional fixture to an isolated warehouse path per run.
"""

from __future__ import absolute_import, division, print_function

import os
import subprocess

import pytest

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf

PAIMON_PK_MOR = 'functional_parquet.paimon_pk_mor'

# Snapshot-4 baseline (merged PK state) documented in paimon-time-travel.test.
BASELINE_ROWS = [
    (1, 'a', '1.10', 0),
    (2, 'b2', '22.20', 0),
    (4, 'd2', '44.40', 1),
    (5, 'e', '5.50', 1),
    (6, 'f', '6.60', 0),
]


@SkipIf.not_hdfs
class TestPaimonInsertPkMorOverwrite(ImpalaTestSuite):
  """PI-OW-PK-PART-* / PISDK-OW-PK-PART-* on cloned paimon_pk_mor."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertPkMorOverwrite, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _hdfs(self, *args):
    cmd = [os.path.join(os.environ['HADOOP_HOME'], 'bin', 'hdfs'), 'dfs'] + list(args)
    return subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          universal_newlines=True, check=False)

  def _clone_pk_mor(self, unique_database, table_name):
    src = self._get_table_location(PAIMON_PK_MOR)
    assert src, 'missing location for %s' % PAIMON_PK_MOR
    safe_db = unique_database.replace('`', '').replace('.', '_')
    dest = '/test-warehouse/paimon_pk_mor_ow/%s/%s' % (safe_db, table_name)
    self._hdfs('-rm', '-r', '-f', dest)
    cp = self._hdfs('-cp', src, dest)
    assert cp.returncode == 0, 'hdfs cp failed: %s' % cp.stderr
    tbl = '%s.%s' % (unique_database, table_name)
    self.client.execute('DROP TABLE IF EXISTS %s' % tbl)
    self.client.execute(
        'CREATE EXTERNAL TABLE %s STORED AS PAIMON LOCATION "%s"' % (tbl, dest))
    return tbl

  def _query_rows(self, tbl):
    result = self.execute_query('SELECT id, name, amount, part FROM %s ORDER BY id, part'
                                % tbl)
    return [tuple(str(v) if v is not None else 'NULL' for v in row)
            for row in result.data]

  def _sdk_rows(self, table_location):
    impala_home = os.environ['IMPALA_HOME']
    java_home = os.environ.get('JAVA_HOME')
    java_bin = os.path.join(java_home, 'bin', 'java') if java_home else 'java'
    classpath = os.environ.get('CLASSPATH', '')
    test_classes = os.path.join(impala_home, 'fe', 'target', 'test-classes')
    full_cp = test_classes + (':' + classpath if classpath else '')
    cmd = [java_bin, '-cp', full_cp,
           'org.apache.impala.util.paimon.PaimonSdkTableReaderMain', table_location]
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          universal_newlines=True, check=False)
    assert proc.returncode == 0, proc.stderr
    return sorted(ln for ln in proc.stdout.splitlines() if ln.strip())

  def _assert_baseline(self, tbl):
    assert self._query_rows(tbl) == [
        [str(c) for c in row] for row in BASELINE_ROWS]

  @pytest.mark.execute_serially
  def test_pi_ow_pk_part_static(self, unique_database):
    """PI-OW-PK-PART-STATIC: static overwrite one partition on HASH_FIXED PK MOR."""
    tbl = self._clone_pk_mor(unique_database, 'pk_mor_static')
    self._assert_baseline(tbl)
    self.client.execute(
        "INSERT OVERWRITE %s PARTITION (part=0) VALUES (10, 'x', 10.00)" % tbl)
    expected = [
        ['10', 'x', '10.00', '0'],
        ['4', 'd2', '44.40', '1'],
        ['5', 'e', '5.50', '1'],
    ]
    assert self._query_rows(tbl) == expected
    loc = self._get_table_location(tbl)
    sdk = self._sdk_rows(loc)
    assert sdk == [
        'id=10|name=x|amount=10.00|part=0',
        'id=4|name=d2|amount=44.40|part=1',
        'id=5|name=e|amount=5.50|part=1',
    ], sdk

  @pytest.mark.execute_serially
  def test_pi_ow_pk_part_static_empty(self, unique_database):
    """PI-OW-PK-PART-STATIC-EMPTY: empty static overwrite clears the partition."""
    tbl = self._clone_pk_mor(unique_database, 'pk_mor_static_empty')
    self.client.execute(
        "INSERT OVERWRITE %s PARTITION (part=0) "
        "SELECT id, name, amount FROM %s WHERE id < 0" % (tbl, tbl))
    assert self._query_rows(tbl) == [
        ['4', 'd2', '44.40', '1'],
        ['5', 'e', '5.50', '1'],
    ]

  @pytest.mark.execute_serially
  def test_pi_ow_pk_part_dynamic(self, unique_database):
    """PI-OW-PK-PART-DYNAMIC: dynamic overwrite touches only partitions with rows."""
    tbl = self._clone_pk_mor(unique_database, 'pk_mor_dyn')
    self.client.execute(
        "INSERT OVERWRITE %s PARTITION (part) VALUES (40, 'n', 40.00, 1)" % tbl)
    expected = [
        ['1', 'a', '1.10', '0'],
        ['2', 'b2', '22.20', '0'],
        ['40', 'n', '40.00', '1'],
        ['6', 'f', '6.60', '0'],
    ]
    assert self._query_rows(tbl) == expected

  @pytest.mark.execute_serially
  def test_pi_ow_pk_part_dynamic_multi(self, unique_database):
    """PI-OW-PK-PART-DYNAMIC-MULTI: dynamic overwrite across multiple partitions."""
    tbl = self._clone_pk_mor(unique_database, 'pk_mor_dyn_multi')
    self.client.execute(
        "INSERT OVERWRITE %s PARTITION (part) VALUES "
        "(11, 'p0', 11.00, 0), (41, 'p1', 41.00, 1)" % tbl)
    expected = [
        ['11', 'p0', '11.00', '0'],
        ['41', 'p1', '41.00', '1'],
    ]
    assert self._query_rows(tbl) == expected

  @pytest.mark.execute_serially
  def test_pi_ow_pk_part_dynamic_empty(self, unique_database):
    """PI-OW-PK-PART-DYNAMIC-EMPTY: empty dynamic overwrite is a no-op."""
    tbl = self._clone_pk_mor(unique_database, 'pk_mor_dyn_empty')
    self.client.execute(
        "INSERT OVERWRITE %s PARTITION (part) "
        "SELECT id, name, amount, part FROM %s WHERE id < 0" % (tbl, tbl))
    self._assert_baseline(tbl)

  @pytest.mark.execute_serially
  def test_pinat_ow_pk_part_static(self, unique_database):
    """PINAT-OW-PK-PART-STATIC: NATIVE write route on partitioned PK MOR."""
    tbl = self._clone_pk_mor(unique_database, 'pk_mor_nat_static')
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self.client.execute(
          "INSERT OVERWRITE %s PARTITION (part=0) VALUES (12, 'y', 12.00)" % tbl)
      assert self._query_rows(tbl) == [
          ['12', 'y', '12.00', '0'],
          ['4', 'd2', '44.40', '1'],
          ['5', 'e', '5.50', '1'],
      ]
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')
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

"""Plan 04: bucket-mode INSERT OVERWRITE (HASH_DYNAMIC, HASH_FIXED, UNAWARE, mod).

Impala writes; Paimon 2.1.0 SDK readback verifies replacement scope and merged PK rows.
HASH_DYNAMIC cases force JNI (WM5); NATIVE rejection is covered in QueryTest PIN-NATIVE-DYNAMIC.
"""

from __future__ import absolute_import, division, print_function

import os
import subprocess

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonInsertBucketOverwrite(ImpalaTestSuite):
  """PI-OW-HASH-* / PI-OW-UNAWARE-* / PI-OW-MOD-BUCKET overwrite coverage."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertBucketOverwrite, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _sdk_rows(self, table_location):
    impala_home = os.environ['IMPALA_HOME']
    java_home = os.environ.get('JAVA_HOME')
    java_bin = os.path.join(java_home, 'bin', 'java') if java_home else 'java'
    classpath = os.environ.get('CLASSPATH', '')
    test_classes = os.path.join(impala_home, 'fe', 'target', 'test-classes')
    full_cp = test_classes + (':' + classpath if classpath else '')
    cmd = [
        java_bin, '-cp', full_cp,
        'org.apache.impala.util.paimon.PaimonSdkTableReaderMain',
        table_location,
    ]
    proc = subprocess.run(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        universal_newlines=True, check=False)
    assert proc.returncode == 0, proc.stderr
    return sorted(ln for ln in proc.stdout.splitlines() if ln.strip())

  def _run_case(self, unique_database, suffix, create_sql, seed_sql, overwrite_sql,
                expected_rows, write_type='JNI'):
    """Create, seed, overwrite under PAIMON_WRITE_TYPE, then SDK row oracle."""
    tbl = '%s.%s' % (unique_database, suffix)
    self.client.execute('SET PAIMON_WRITE_TYPE=%s' % write_type)
    try:
      self.client.execute(create_sql % tbl)
      if seed_sql:
        self.client.execute(seed_sql % tbl)
      self.client.execute(overwrite_sql % tbl)
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')
    location = self._get_table_location(tbl)
    assert self._sdk_rows(location) == sorted(expected_rows)

  def test_pi_ow_hash_dynamic_whole(self, unique_database):
    """PI-OW-HASH-DYNAMIC-WHOLE: bucket=-1 PK whole-table overwrite (JNI)."""
    create = (
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ('bucket'='-1')")
    self._run_case(
        unique_database, 'ow_hash_dyn_whole', create,
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        "INSERT OVERWRITE %s VALUES (2, 'b2'), (4, 'd')",
        ['id=2|name=b2', 'id=4|name=d'])

  def test_pi_ow_hash_dynamic_static(self, unique_database):
    """PI-OW-HASH-DYNAMIC-STATIC: static partition overwrite on HASH_DYNAMIC PK."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id, dt)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON "
        "TBLPROPERTIES ('bucket'='-1')")
    self._run_case(
        unique_database, 'ow_hash_dyn_static', create,
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 'a', 'p1'), (2, 'b', 'p2'), (3, 'c', 'p1')",
        "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (10, 'x')",
        ['id=10|name=x|dt=p1', 'id=2|name=b|dt=p2'])

  def test_pi_ow_hash_dynamic_dynamic(self, unique_database):
    """PI-OW-HASH-DYNAMIC-DYNAMIC: dynamic partition overwrite; empty input is no-op."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id, dt)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON "
        "TBLPROPERTIES ('bucket'='-1')")
    tbl = '%s.ow_hash_dyn_dynamic' % unique_database
    self.client.execute('SET PAIMON_WRITE_TYPE=JNI')
    try:
      self.client.execute(create % tbl)
      self.client.execute(
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'a', 'p1'), (2, 'b', 'p2'), (3, 'c', 'p3')" % tbl)
      self.client.execute(
          "INSERT OVERWRITE %s PARTITION (dt) VALUES "
          "(10, 'x', 'p1'), (20, 'y', 'p2')" % tbl)
      loc = self._get_table_location(tbl)
      assert self._sdk_rows(loc) == [
          'id=10|name=x|dt=p1',
          'id=20|name=y|dt=p2',
          'id=3|name=c|dt=p3',
      ]
      self.client.execute(
          "INSERT OVERWRITE %s PARTITION (dt) "
          "SELECT id, name, dt FROM %s WHERE id < 0" % (tbl, tbl))
      assert self._sdk_rows(loc) == [
          'id=10|name=x|dt=p1',
          'id=20|name=y|dt=p2',
          'id=3|name=c|dt=p3',
      ]
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')

  def test_pi_ow_hash_fixed_partitioned(self, unique_database):
    """PI-OW-HASH-FIXED-PARTITIONED: fixed-bucket PK with static/dynamic OW."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON "
        "TBLPROPERTIES ('bucket'='2', 'bucket-key'='id')")
    tbl = '%s.ow_hash_fixed_part' % unique_database
    self._run_case(
        unique_database, 'ow_hash_fixed_part', create,
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 'a', 'p1'), (2, 'b', 'p2')",
        "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (9, 'n')",
        ['id=9|name=n|dt=p1', 'id=2|name=b|dt=p2'])
    self.client.execute(
        "INSERT OVERWRITE %s PARTITION (dt) VALUES (3, 'c', 'p2')" % tbl)
    assert self._sdk_rows(self._get_table_location(tbl)) == [
        'id=3|name=c|dt=p2',
        'id=9|name=n|dt=p1',
    ]

  def test_pi_ow_unaware_whole(self, unique_database):
    """PI-OW-UNAWARE-WHOLE: append-only unpartitioned overwrite."""
    create = 'CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON'
    self._run_case(
        unique_database, 'ow_unaware_whole', create,
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b')",
        "INSERT OVERWRITE %s VALUES (9, 'z')",
        ['id=9|name=z'])

  def test_pi_ow_unaware_static(self, unique_database):
    """PI-OW-UNAWARE-STATIC: append partitioned static overwrite."""
    create = (
        'CREATE TABLE %s (id INT, name STRING) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self._run_case(
        unique_database, 'ow_unaware_static', create,
        "INSERT INTO %s PARTITION (dt) VALUES (1, 'a', 'p1'), (2, 'b', 'p2')",
        "INSERT OVERWRITE %s PARTITION (dt='p2') VALUES (20, 'y')",
        ['id=1|name=a|dt=p1', 'id=20|name=y|dt=p2'])

  def test_pi_ow_mod_bucket(self, unique_database):
    """PI-OW-MOD-BUCKET: mod bucket function whole-table overwrite."""
    create = (
        'CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON '
        "TBLPROPERTIES ('bucket'='4', 'bucket-key'='id', "
        "'bucket-function.type'='mod')")
    self._run_case(
        unique_database, 'ow_mod_bucket', create,
        "INSERT INTO %s VALUES (1, 'a'), (-1, 'neg'), (100, 'big')",
        "INSERT OVERWRITE %s VALUES (2, 'b'), (3, 'c')",
        ['id=2|name=b', 'id=3|name=c'])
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

"""Representative Impala INSERT → Paimon SDK 2.1.0 read verification.

Creates tables and writes via Impala, then opens the table path with Impala's
bundled Paimon 2.1.0 runtime (PaimonSdkTableReaderMain) and asserts the
logical rows match. Covers append, PK upsert, and static partition overwrite.
"""

from __future__ import absolute_import, division, print_function

import os
import subprocess

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonInsertSdkVerify(ImpalaTestSuite):
  """PISDK-* checks: Impala write, independent SDK 2.1.0 read."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertSdkVerify, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _sdk_rows(self, table_location):
    """Run PaimonSdkTableReaderMain against table_location; return sorted lines."""
    impala_home = os.environ['IMPALA_HOME']
    java_home = os.environ.get('JAVA_HOME')
    java_bin = (os.path.join(java_home, 'bin', 'java') if java_home
                else 'java')
    classpath = os.environ.get('CLASSPATH', '')
    test_classes = os.path.join(impala_home, 'fe', 'target', 'test-classes')
    # Prefer FE test-classes so the helper Main is found without a full FE jar rebuild
    # of production sources.
    full_cp = test_classes + (':' + classpath if classpath else '')
    cmd = [
        java_bin, '-cp', full_cp,
        'org.apache.impala.util.paimon.PaimonSdkTableReaderMain',
        table_location,
    ]
    proc = subprocess.run(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        universal_newlines=True, check=False)
    assert proc.returncode == 0, (
        'PaimonSdkTableReaderMain failed (rc=%s)\nstdout:\n%s\nstderr:\n%s'
        % (proc.returncode, proc.stdout, proc.stderr))
    lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
    return lines

  def test_paimon_insert_sdk_append(self, unique_database):
    """PISDK-APPEND: nonempty append-only INSERT visible to SDK reader."""
    tbl = '%s.sdk_append' % unique_database
    self.client.execute(
        'CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON' % tbl)
    self.client.execute(
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, NULL)" % tbl)
    location = self._get_table_location(tbl)
    rows = self._sdk_rows(location)
    assert rows == [
        'id=1|name=a',
        'id=2|name=b',
        'id=3|name=NULL',
    ], rows

  def test_paimon_insert_sdk_key_dynamic(self, unique_database):
    """PISDK-KEY-DYNAMIC: cross-partition PK upsert visible to SDK reader."""
    tbl = '%s.sdk_key_dynamic' % unique_database
    self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=SINGLE')
    try:
      self.client.execute(
          'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
          'PARTITIONED BY (dt STRING) STORED AS PAIMON' % tbl)
      self.client.execute(
          "INSERT INTO %s PARTITION (dt) VALUES (1, 'a', 'p1')" % tbl)
      self.client.execute(
          "INSERT INTO %s PARTITION (dt) VALUES (1, 'b', 'p2')" % tbl)
      location = self._get_table_location(tbl)
      rows = self._sdk_rows(location)
      assert rows == [
          'id=1|name=b|dt=p2',
      ], rows
    finally:
      self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=OFF')

  def test_paimon_insert_sdk_pk_upsert(self, unique_database):
    """PISDK-PK: duplicate primary keys merge to the latest value."""
    tbl = '%s.sdk_pk' % unique_database
    self.client.execute(
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ('bucket'='1')" % tbl)
    self.client.execute(
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b')" % tbl)
    self.client.execute(
        "INSERT INTO %s VALUES (2, 'bb'), (3, 'c')" % tbl)
    location = self._get_table_location(tbl)
    rows = self._sdk_rows(location)
    assert rows == [
        'id=1|name=a',
        'id=2|name=bb',
        'id=3|name=c',
    ], rows

  def test_paimon_insert_sdk_changelog_lookup(self, unique_database):
    """PISDK-CHANGELOG-LOOKUP: lookup producer upsert merges for SDK readers."""
    tbl = '%s.sdk_cl_lookup' % unique_database
    self.client.execute(
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='2', 'changelog-producer'='lookup')" % tbl)
    self.client.execute("INSERT INTO %s VALUES (1, 'a')" % tbl)
    self.client.execute(
        "INSERT INTO %s VALUES (1, 'a2'), (2, 'b')" % tbl)
    location = self._get_table_location(tbl)
    rows = self._sdk_rows(location)
    assert rows == [
        'id=1|name=a2',
        'id=2|name=b',
    ], rows

  def test_paimon_insert_sdk_static_overwrite(self, unique_database):
    """PISDK-OW-STATIC: static overwrite replaces one partition; others remain."""
    tbl = '%s.sdk_part' % unique_database
    self.client.execute(
        'CREATE TABLE %s (id INT, name STRING) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON' % tbl)
    self.client.execute(
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 'a', 'p1'), (2, 'b', 'p2'), (3, 'c', 'p1')" % tbl)
    self.client.execute(
        "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (10, 'x')" % tbl)
    location = self._get_table_location(tbl)
    rows = self._sdk_rows(location)
    assert rows == [
        'id=10|name=x|dt=p1',
        'id=2|name=b|dt=p2',
    ], rows

  def test_paimon_insert_sdk_native_dv(self, unique_database):
    """PISDK-NATIVE-DV: NATIVE DV upsert merges for the SDK reader."""
    tbl = '%s.sdk_native_dv' % unique_database
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self.client.execute(
          "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
          "STORED AS PAIMON TBLPROPERTIES ("
          "'bucket'='2', 'deletion-vectors.enabled'='true')" % tbl)
      self.client.execute(
          "INSERT INTO %s VALUES (1, 'a'), (2, 'b')" % tbl)
      self.client.execute(
          "INSERT INTO %s VALUES (1, 'a2')" % tbl)
      location = self._get_table_location(tbl)
      rows = self._sdk_rows(location)
      assert rows == [
          'id=1|name=a2',
          'id=2|name=b',
      ], rows
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')

  def test_paimon_insert_sdk_native_file_index(self, unique_database):
    """PISDK-NATIVE-FILE-INDEX: NATIVE bloom-index append readable by SDK."""
    tbl = '%s.sdk_native_bloom' % unique_database
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self.client.execute(
          "CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON "
          "TBLPROPERTIES ('file-index.bloom-filter.columns'='id')" % tbl)
      self.client.execute(
          "INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, NULL)" % tbl)
      location = self._get_table_location(tbl)
      rows = self._sdk_rows(location)
      assert rows == [
          'id=1|name=a',
          'id=2|name=b',
          'id=3|name=NULL',
      ], rows
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')
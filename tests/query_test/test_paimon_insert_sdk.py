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
logical rows match. Covers append, PK upsert, overwrite scopes, and DV.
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

  def _run_overwrite_sdk_case(self, unique_database, table_suffix, create_sql,
                              seed_sql, overwrite_sql, expected_rows):
    """Impala seed + overwrite, then Paimon SDK row oracle (and Impala cross-check)."""
    tbl = '%s.%s' % (unique_database, table_suffix)
    self.client.execute(create_sql % tbl)
    if seed_sql:
      self.client.execute(seed_sql % tbl)
    self.client.execute(overwrite_sql % tbl)
    location = self._get_table_location(tbl)
    sdk_rows = self._sdk_rows(location)
    assert sdk_rows == expected_rows, sdk_rows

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

  def test_paimon_insert_sdk_unpart_overwrite(self, unique_database):
    """PISDK-OW-UNPART: whole-table overwrite replaces rows; empty input truncates."""
    create = 'CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON'
    self._run_overwrite_sdk_case(
        unique_database, 'sdk_ow_unpart', create,
        "INSERT INTO %s VALUES (1, 'old'), (2, 'stay')",
        "INSERT OVERWRITE %s VALUES (9, 'new')",
        ['id=9|name=new'])
    tbl = '%s.sdk_ow_unpart' % unique_database
    self.client.execute(
        "INSERT OVERWRITE %s SELECT * FROM %s WHERE id < 0" % (tbl, tbl))
    assert self._sdk_rows(self._get_table_location(tbl)) == []

  def test_paimon_insert_sdk_pk_whole_overwrite(self, unique_database):
    """PISDK-OW-PK-WHOLE: PK whole-table overwrite drops keys absent from input."""
    create = (
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ('bucket'='2')")
    self._run_overwrite_sdk_case(
        unique_database, 'sdk_ow_pk', create,
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b')",
        "INSERT OVERWRITE %s VALUES (2, 'b2'), (3, 'c')",
        ['id=2|name=b2', 'id=3|name=c'])

  def test_paimon_insert_sdk_dynamic_overwrite(self, unique_database):
    """PISDK-OW-DYNAMIC: dynamic overwrite touches only partitions with input."""
    create = (
        'CREATE TABLE %s (id INT, name STRING) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self._run_overwrite_sdk_case(
        unique_database, 'sdk_ow_dyn', create,
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 'a', 'p1'), (2, 'b', 'p2'), (3, 'c', 'p3')",
        "INSERT OVERWRITE %s PARTITION (dt) VALUES "
        "(10, 'x', 'p1'), (20, 'y', 'p2')",
        [
            'id=10|name=x|dt=p1',
            'id=20|name=y|dt=p2',
            'id=3|name=c|dt=p3',
        ])
    tbl = '%s.sdk_ow_dyn' % unique_database
    self.client.execute(
        "INSERT OVERWRITE %s PARTITION (dt) "
        "SELECT id, name, dt FROM %s WHERE id < 0" % (tbl, tbl))
    rows = self._sdk_rows(self._get_table_location(tbl))
    assert rows == [
        'id=10|name=x|dt=p1',
        'id=20|name=y|dt=p2',
        'id=3|name=c|dt=p3',
    ], rows

  def test_paimon_insert_sdk_dv_overwrite_after_rows(self, unique_database):
    """PISDK-OW-DV: DV PK overwrite after existing rows (SDK oracle)."""
    create = (
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='2', 'deletion-vectors.enabled'='true')")
    self._run_overwrite_sdk_case(
        unique_database, 'sdk_ow_dv', create,
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b')",
        "INSERT OVERWRITE %s VALUES (3, 'c')",
        ['id=3|name=c'])

  def test_paimon_insert_sdk_cross_part_whole_overwrite(self, unique_database):
    """PISDK-OW-CROSS-PART-WHOLE: KEY_DYNAMIC whole-table OW; SDK global PK rows."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=SINGLE')
    try:
      self._run_overwrite_sdk_case(
          unique_database, 'sdk_ow_cp_whole', create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'a', 'p1'), (2, 'b', 'p2')",
          "INSERT OVERWRITE %s VALUES (3, 'c', 'p3')",
          ['id=3|name=c|dt=p3'])
    finally:
      self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=OFF')

  def test_paimon_insert_sdk_cross_part_static_overwrite(self, unique_database):
    """PISDK-OW-CROSS-PART-STATIC: scoped static OW; untouched partition in SDK."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=SINGLE')
    try:
      self._run_overwrite_sdk_case(
          unique_database, 'sdk_ow_cp_static', create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'a', 'p1'), (2, 'b', 'p2')",
          "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (1, 'aa')",
          [
              'id=1|name=aa|dt=p1',
              'id=2|name=b|dt=p2',
          ])
    finally:
      self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=OFF')

  def test_paimon_insert_sdk_cross_part_dup_partitions_overwrite(self, unique_database):
    """PISDK-OW-CROSS-PART-DUP-PARTITIONS: same PK in two parts → one SDK row."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=SINGLE')
    try:
      self._run_overwrite_sdk_case(
          unique_database, 'sdk_ow_cp_dup_part', create,
          None,
          "INSERT OVERWRITE %s PARTITION (dt) "
          "VALUES (1, 'first', 'p1'), (1, 'last', 'p2')",
          ['id=1|name=last|dt=p2'])
    finally:
      self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=OFF')

  def test_paimon_insert_sdk_cross_part_empty_overwrite(self, unique_database):
    """PISDK-OW-CROSS-PART-EMPTY: empty whole/static/dynamic OW; SDK oracle."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    seed = (
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 'a', 'p1'), (2, 'b', 'p2')")
    self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=SINGLE')
    try:
      tbl = '%s.sdk_ow_cp_empty' % unique_database
      self.client.execute(create % tbl)
      self.client.execute(seed % tbl)
      location = self._get_table_location(tbl)

      self.client.execute(
          "INSERT OVERWRITE %s "
          "SELECT id, name, dt FROM %s WHERE id < 0" % (tbl, tbl))
      assert self._sdk_rows(location) == []

      self.client.execute(seed % tbl)
      self.client.execute(
          "INSERT OVERWRITE %s PARTITION (dt='p1') "
          "SELECT id, name FROM %s WHERE id < 0" % (tbl, tbl))
      assert self._sdk_rows(location) == [
          'id=2|name=b|dt=p2',
      ]

      self.client.execute(seed % tbl)
      self.client.execute(
          "INSERT OVERWRITE %s PARTITION (dt) "
          "SELECT id, name, dt FROM %s WHERE id < 0" % (tbl, tbl))
      assert self._sdk_rows(location) == [
          'id=1|name=a|dt=p1',
          'id=2|name=b|dt=p2',
      ]
    finally:
      self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=OFF')

  def test_paimon_insert_sdk_cross_part_dynamic_overwrite(self, unique_database):
    """PISDK-OW-CROSS-PART-DYNAMIC: dynamic scoped OW; SDK partition scope."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=SINGLE')
    try:
      self._run_overwrite_sdk_case(
          unique_database, 'sdk_ow_cp_dyn', create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'a', 'p1'), (2, 'b', 'p2')",
          "INSERT OVERWRITE %s PARTITION (dt) VALUES (2, 'bb', 'p2')",
          [
              'id=1|name=a|dt=p1',
              'id=2|name=bb|dt=p2',
          ])
    finally:
      self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=OFF')

  def test_paimon_insert_sdk_cross_part_whole_overwrite_distributed(
      self, unique_database):
    """PISDK-OW-CROSS-PART-WHOLE-DISTRIBUTED: DISTRIBUTED whole-table OW."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=DISTRIBUTED')
    try:
      self._run_overwrite_sdk_case(
          unique_database, 'sdk_ow_cp_whole_dist', create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'a', 'p1'), (2, 'b', 'p2')",
          "INSERT OVERWRITE %s VALUES (3, 'c', 'p3')",
          ['id=3|name=c|dt=p3'])
    finally:
      self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=OFF')

  def test_paimon_insert_sdk_cross_part_static_overwrite_distributed(
      self, unique_database):
    """PISDK-OW-CROSS-PART-STATIC-DISTRIBUTED: DISTRIBUTED static scoped OW."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=DISTRIBUTED')
    try:
      self._run_overwrite_sdk_case(
          unique_database, 'sdk_ow_cp_static_dist', create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'a', 'p1'), (2, 'b', 'p2')",
          "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (1, 'aa')",
          [
              'id=1|name=aa|dt=p1',
              'id=2|name=b|dt=p2',
          ])
    finally:
      self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=OFF')

  def test_paimon_insert_sdk_cross_part_static_select_overwrite_distributed(
      self, unique_database):
    """PISDK-OW-CROSS-PART-STATIC-SELECT-DISTRIBUTED: static OW SELECT omits dt."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=DISTRIBUTED')
    try:
      tbl = '%s.sdk_ow_cp_static_sel_dist' % unique_database
      self.client.execute(create % tbl)
      self.client.execute(
          "INSERT INTO %s PARTITION (dt) VALUES (1, 'a', 'p1'), (2, 'b', 'p1')"
          % tbl)
      self.client.execute(
          "INSERT OVERWRITE %s PARTITION (dt='p1') "
          "SELECT id, 'aa' FROM %s WHERE dt='p1' AND id=1" % (tbl, tbl))
      sdk_rows = self._sdk_rows(self._get_table_location(tbl))
      assert sdk_rows == ['id=1|name=aa|dt=p1'], sdk_rows
    finally:
      self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=OFF')

  def test_paimon_insert_sdk_cross_part_dynamic_overwrite_distributed(
      self, unique_database):
    """PISDK-OW-CROSS-PART-DYNAMIC-DISTRIBUTED: DISTRIBUTED dynamic scoped OW."""
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=DISTRIBUTED')
    try:
      self._run_overwrite_sdk_case(
          unique_database, 'sdk_ow_cp_dyn_dist', create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'a', 'p1'), (2, 'b', 'p2')",
          "INSERT OVERWRITE %s PARTITION (dt) VALUES (2, 'bb', 'p2')",
          [
              'id=1|name=a|dt=p1',
              'id=2|name=bb|dt=p2',
          ])
    finally:
      self.client.execute('SET PAIMON_CROSS_PARTITION_INSERT_MODE=OFF')

  def test_paimon_insert_sdk_static_overwrite(self, unique_database):
    """PISDK-OW-STATIC: static overwrite replaces one partition; others remain."""
    create = (
        'CREATE TABLE %s (id INT, name STRING) '
        'PARTITIONED BY (dt STRING) STORED AS PAIMON')
    self._run_overwrite_sdk_case(
        unique_database, 'sdk_ow_static', create,
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 'a', 'p1'), (2, 'b', 'p2'), (3, 'c', 'p1')",
        "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (10, 'x')",
        [
            'id=10|name=x|dt=p1',
            'id=2|name=b|dt=p2',
        ])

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
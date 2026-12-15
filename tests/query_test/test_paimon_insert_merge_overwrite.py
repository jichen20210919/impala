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

"""Plan 03: merge-engine and changelog-producer INSERT OVERWRITE semantics.

Overwrite replaces in-scope state; replacement rows apply merge-engine rules only
within the input batch. Paimon 2.1.x overwrite does not emit changelog increments —
tests assert final SDK rows, not incremental changelog files.
"""

from __future__ import absolute_import, division, print_function

import os
import subprocess

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonInsertMergeOverwrite(ImpalaTestSuite):
  """PI-OW-MERGE-* and PI-OW-CHANGELOG-* overwrite coverage."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertMergeOverwrite, cls).add_test_dimensions()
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
    assert proc.returncode == 0, (
        'SDK read failed: %s\n%s' % (proc.returncode, proc.stderr))
    return sorted(ln for ln in proc.stdout.splitlines() if ln.strip())

  def _assert_rows(self, tbl, expected_rows):
    location = self._get_table_location(tbl)
    sdk = self._sdk_rows(location)
    assert sdk == sorted(expected_rows), sdk

  def _run_overwrite(self, tbl, create_sql, seed_sql, overwrite_sql):
    self.client.execute(create_sql % tbl)
    if seed_sql:
      self.client.execute(seed_sql % tbl)
    self.client.execute(overwrite_sql % tbl)

  def test_pi_ow_merge_agg_whole(self, unique_database):
    """PI-OW-MERGE-AGG-WHOLE: aggregates apply to replacement input only."""
    tbl = '%s.ow_merge_agg_whole' % unique_database
    create = (
        "CREATE TABLE %s (id INT, amount BIGINT, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'merge-engine'='aggregation', "
        "'fields.amount.aggregate-function'='sum')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s VALUES (1, 10), (2, 5)" % tbl,
        "INSERT OVERWRITE %s VALUES (1, 20), (1, 30)" % tbl)
    self._assert_rows(tbl, ['id=1|amount=50'])

  def test_pi_ow_merge_agg_static(self, unique_database):
    """PI-OW-MERGE-AGG-STATIC: static partition overwrites one scope."""
    tbl = '%s.ow_merge_agg_static' % unique_database
    create = (
        'CREATE TABLE %s (id INT, amount BIGINT, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'merge-engine'='aggregation', "
        "'fields.amount.aggregate-function'='sum')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 10, 'p1'), (2, 5, 'p2')" % tbl,
        "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (1, 20), (1, 30)" % tbl)
    self._assert_rows(tbl, [
        'id=1|amount=50|dt=p1',
        'id=2|amount=5|dt=p2',
    ])

  def test_pi_ow_merge_agg_dynamic(self, unique_database):
    """PI-OW-MERGE-AGG-DYNAMIC: dynamic partition aggregation overwrite."""
    tbl = '%s.ow_merge_agg_dyn' % unique_database
    create = (
        'CREATE TABLE %s (id INT, amount BIGINT, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'merge-engine'='aggregation', "
        "'fields.amount.aggregate-function'='sum')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 10, 'p1'), (2, 5, 'p2')" % tbl,
        "INSERT OVERWRITE %s PARTITION (dt) VALUES (1, 20, 'p1'), (1, 30, 'p1')"
        % tbl)
    self._assert_rows(tbl, [
        'id=1|amount=50|dt=p1',
        'id=2|amount=5|dt=p2',
    ])

  def test_pi_ow_merge_partial_whole(self, unique_database):
    """PI-OW-MERGE-PARTIAL-WHOLE: null fields do not erase within replacement."""
    tbl = '%s.ow_merge_partial_whole' % unique_database
    create = (
        "CREATE TABLE %s (id INT, name STRING, note STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'merge-engine'='partial-update', "
        "'deletion-vectors.enabled'='false')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s VALUES (1, 'seed', 'gone'), (2, 'b', 'x')" % tbl,
        "INSERT OVERWRITE %s VALUES "
        "(1, NULL, 'n1'), (1, 'a', NULL)" % tbl)
    self._assert_rows(tbl, ['id=1|name=a|note=n1'])

  def test_pi_ow_merge_partial_static(self, unique_database):
    """PI-OW-MERGE-PARTIAL-STATIC: partial-update on one partition."""
    tbl = '%s.ow_merge_partial_static' % unique_database
    create = (
        'CREATE TABLE %s (id INT, name STRING, note STRING, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'merge-engine'='partial-update', "
        "'deletion-vectors.enabled'='false')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 'a', 'n1', 'p1'), (2, 'b', 'n2', 'p2')" % tbl,
        "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES "
        "(1, NULL, 'n3')" % tbl)
    self._assert_rows(tbl, [
        'id=1|name=a|note=n3|dt=p1',
        'id=2|name=b|note=n2|dt=p2',
    ])

  def test_pi_ow_merge_partial_dynamic(self, unique_database):
    """PI-OW-MERGE-PARTIAL-DYNAMIC: partial-update on dynamic partition scope."""
    tbl = '%s.ow_merge_partial_dyn' % unique_database
    create = (
        'CREATE TABLE %s (id INT, name STRING, note STRING, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'merge-engine'='partial-update', "
        "'deletion-vectors.enabled'='false')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 'a', 'n1', 'p1'), (2, 'b', 'n2', 'p2')" % tbl,
        "INSERT OVERWRITE %s PARTITION (dt) VALUES (1, NULL, 'n3', 'p1')" % tbl)
    self._assert_rows(tbl, [
        'id=1|name=a|note=n3|dt=p1',
        'id=2|name=b|note=n2|dt=p2',
    ])

  def test_pi_ow_merge_first_row_whole(self, unique_database):
    """PI-OW-MERGE-FIRST-ROW-WHOLE: pre-overwrite rows do not win."""
    tbl = '%s.ow_merge_first_row_whole' % unique_database
    create = (
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'merge-engine'='first-row', "
        "'deletion-vectors.enabled'='false')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s VALUES (1, 'old'), (2, 'stay')" % tbl,
        "INSERT OVERWRITE %s VALUES (1, 'first'), (1, 'second')" % tbl)
    self._assert_rows(tbl, ['id=1|name=first'])

  def test_pi_ow_merge_first_row_static(self, unique_database):
    """PI-OW-MERGE-FIRST-ROW-STATIC: static partition first-row overwrite."""
    tbl = '%s.ow_merge_first_row_static' % unique_database
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'merge-engine'='first-row', "
        "'deletion-vectors.enabled'='false')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 'old', 'p1'), (2, 'p2', 'p2')" % tbl,
        "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (1, 'winner')" % tbl)
    self._assert_rows(tbl, [
        'id=1|name=winner|dt=p1',
        'id=2|name=p2|dt=p2',
    ])

  def test_pi_ow_merge_first_row_dynamic(self, unique_database):
    """PI-OW-MERGE-FIRST-ROW-DYNAMIC: dynamic partition first-row overwrite."""
    tbl = '%s.ow_merge_first_row_dyn' % unique_database
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'merge-engine'='first-row', "
        "'deletion-vectors.enabled'='false')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s PARTITION (dt) VALUES "
        "(1, 'old', 'p1'), (2, 'stay', 'p2')" % tbl,
        "INSERT OVERWRITE %s PARTITION (dt) VALUES "
        "(1, 'first', 'p1'), (1, 'second', 'p1')" % tbl)
    self._assert_rows(tbl, [
        'id=1|name=first|dt=p1',
        'id=2|name=stay|dt=p2',
    ])

  def test_pi_ow_changelog_lookup(self, unique_database):
    """PI-OW-CHANGELOG-LOOKUP: lookup producer; final rows match dedup overwrite."""
    tbl = '%s.ow_cl_lookup' % unique_database
    create = (
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='2', 'changelog-producer'='lookup')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b')" % tbl,
        "INSERT OVERWRITE %s VALUES (2, 'b2'), (3, 'c')" % tbl)
    self._assert_rows(tbl, ['id=2|name=b2', 'id=3|name=c'])

  def test_pi_ow_changelog_none(self, unique_database):
    """PI-OW-CHANGELOG-NONE: none producer whole-table overwrite."""
    tbl = '%s.ow_cl_none' % unique_database
    create = (
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='2', 'changelog-producer'='none')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b')" % tbl,
        "INSERT OVERWRITE %s VALUES (3, 'c')" % tbl)
    self._assert_rows(tbl, ['id=3|name=c'])

  def test_pi_ow_changelog_full_compaction(self, unique_database):
    """PI-OW-CHANGELOG-FULL-COMPACTION: FC producer replacement rows (no OW changelog)."""
    tbl = '%s.ow_cl_fc' % unique_database
    create = (
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='2', 'changelog-producer'='full-compaction', "
        "'full-compaction.delta-commits'='5')")
    self._run_overwrite(
        tbl, create,
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b')" % tbl,
        "INSERT OVERWRITE %s VALUES (4, 'd')" % tbl)
    self._assert_rows(tbl, ['id=4|name=d'])

  def test_pinat_ow_merge_agg_whole(self, unique_database):
    """PINAT-OW-MERGE-AGG: NATIVE aggregation overwrite when eligible."""
    tbl = '%s.ow_nat_agg' % unique_database
    create = (
        "CREATE TABLE %s (id INT, amount BIGINT, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'bucket-key'='id', 'merge-engine'='aggregation', "
        "'fields.amount.aggregate-function'='sum')")
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self._run_overwrite(
          tbl, create,
          "INSERT INTO %s VALUES (1, 1), (2, 2)" % tbl,
          "INSERT OVERWRITE %s VALUES (1, 10), (1, 5)" % tbl)
      self._assert_rows(tbl, ['id=1|amount=15'])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')

  def test_pinat_ow_merge_agg_static(self, unique_database):
    """PINAT-OW-MERGE-AGG-STATIC: NATIVE static partition aggregation OW."""
    tbl = '%s.ow_nat_agg_static' % unique_database
    create = (
        'CREATE TABLE %s (id INT, amount BIGINT, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'bucket-key'='id', 'merge-engine'='aggregation', "
        "'fields.amount.aggregate-function'='sum')")
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self._run_overwrite(
          tbl, create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 10, 'p1'), (2, 5, 'p2')" % tbl,
          "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (1, 20), (1, 30)" % tbl)
      self._assert_rows(tbl, [
          'id=1|amount=50|dt=p1',
          'id=2|amount=5|dt=p2',
      ])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')

  def test_pinat_ow_merge_agg_dynamic(self, unique_database):
    """PINAT-OW-MERGE-AGG-DYNAMIC: NATIVE dynamic partition aggregation OW."""
    tbl = '%s.ow_nat_agg_dyn' % unique_database
    create = (
        'CREATE TABLE %s (id INT, amount BIGINT, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'bucket-key'='id', 'merge-engine'='aggregation', "
        "'fields.amount.aggregate-function'='sum')")
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self._run_overwrite(
          tbl, create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 10, 'p1'), (2, 5, 'p2')" % tbl,
          "INSERT OVERWRITE %s PARTITION (dt) VALUES (1, 20, 'p1'), (1, 30, 'p1')"
          % tbl)
      self._assert_rows(tbl, [
          'id=1|amount=50|dt=p1',
          'id=2|amount=5|dt=p2',
      ])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')

  def test_pinat_ow_merge_first_row_whole(self, unique_database):
    """PINAT-OW-MERGE-FIRST-ROW-WHOLE: NATIVE first-row overwrite oracle."""
    tbl = '%s.ow_nat_first_row_whole' % unique_database
    create = (
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'bucket-key'='id', 'merge-engine'='first-row', "
        "'deletion-vectors.enabled'='false')")
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self._run_overwrite(
          tbl, create,
          "INSERT INTO %s VALUES (1, 'old'), (2, 'stay')" % tbl,
          "INSERT OVERWRITE %s VALUES (1, 'first'), (1, 'second')" % tbl)
      self._assert_rows(tbl, ['id=1|name=first'])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')

  def test_pinat_ow_merge_first_row_static(self, unique_database):
    """PINAT-OW-MERGE-FIRST-ROW-STATIC: NATIVE static partition first-row OW."""
    tbl = '%s.ow_nat_first_row_static' % unique_database
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'bucket-key'='id', 'merge-engine'='first-row', "
        "'deletion-vectors.enabled'='false')")
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self._run_overwrite(
          tbl, create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'old', 'p1'), (2, 'p2', 'p2')" % tbl,
          "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (1, 'winner')" % tbl)
      self._assert_rows(tbl, [
          'id=1|name=winner|dt=p1',
          'id=2|name=p2|dt=p2',
      ])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')

  def test_pinat_ow_merge_first_row_dynamic(self, unique_database):
    """PINAT-OW-MERGE-FIRST-ROW-DYNAMIC: NATIVE dynamic partition first-row OW."""
    tbl = '%s.ow_nat_first_row_dyn' % unique_database
    create = (
        'CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'bucket-key'='id', 'merge-engine'='first-row', "
        "'deletion-vectors.enabled'='false')")
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self._run_overwrite(
          tbl, create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'old', 'p1'), (2, 'stay', 'p2')" % tbl,
          "INSERT OVERWRITE %s PARTITION (dt) VALUES "
          "(1, 'first', 'p1'), (1, 'second', 'p1')" % tbl)
      self._assert_rows(tbl, [
          'id=1|name=first|dt=p1',
          'id=2|name=stay|dt=p2',
      ])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')

  def test_pinat_ow_merge_partial_whole(self, unique_database):
    """PINAT-OW-MERGE-PARTIAL-WHOLE: NATIVE partial-update whole-table OW."""
    tbl = '%s.ow_nat_partial_whole' % unique_database
    create = (
        "CREATE TABLE %s (id INT, name STRING, note STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'bucket-key'='id', 'merge-engine'='partial-update', "
        "'deletion-vectors.enabled'='false')")
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self._run_overwrite(
          tbl, create,
          "INSERT INTO %s VALUES (1, 'seed', 'gone'), (2, 'b', 'x')" % tbl,
          "INSERT OVERWRITE %s VALUES "
          "(1, NULL, 'n1'), (1, 'a', NULL)" % tbl)
      self._assert_rows(tbl, ['id=1|name=a|note=n1'])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')

  def test_pinat_ow_merge_partial_static(self, unique_database):
    """PINAT-OW-MERGE-PARTIAL-STATIC: NATIVE partial-update static partition OW."""
    tbl = '%s.ow_nat_partial_static' % unique_database
    create = (
        'CREATE TABLE %s (id INT, name STRING, note STRING, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'bucket-key'='id', 'merge-engine'='partial-update', "
        "'deletion-vectors.enabled'='false')")
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self._run_overwrite(
          tbl, create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'a', 'n1', 'p1'), (2, 'b', 'n2', 'p2')" % tbl,
          "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES "
          "(1, NULL, 'n3')" % tbl)
      self._assert_rows(tbl, [
          'id=1|name=a|note=n3|dt=p1',
          'id=2|name=b|note=n2|dt=p2',
      ])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')

  def test_pinat_ow_merge_partial_dynamic(self, unique_database):
    """PINAT-OW-MERGE-PARTIAL-DYNAMIC: NATIVE dynamic partition partial-update OW."""
    tbl = '%s.ow_nat_partial_dyn' % unique_database
    create = (
        'CREATE TABLE %s (id INT, name STRING, note STRING, PRIMARY KEY(id)) '
        "PARTITIONED BY (dt STRING) STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='1', 'bucket-key'='id', 'merge-engine'='partial-update', "
        "'deletion-vectors.enabled'='false')")
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self._run_overwrite(
          tbl, create,
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(1, 'a', 'n1', 'p1'), (2, 'b', 'n2', 'p2')" % tbl,
          "INSERT OVERWRITE %s PARTITION (dt) VALUES (1, NULL, 'n3', 'p1')" % tbl)
      self._assert_rows(tbl, [
          'id=1|name=a|note=n3|dt=p1',
          'id=2|name=b|note=n2|dt=p2',
      ])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')
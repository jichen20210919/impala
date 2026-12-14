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

"""Plan 21: bloom/bitmap file-index lifecycle on Paimon INSERT OVERWRITE (NATIVE)."""

from __future__ import absolute_import, division, print_function

import os
import subprocess

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonInsertFileIndexOverwrite(ImpalaTestSuite):
  """PINAT-OW-FILE-INDEX-* selective predicates + SDK rows after overwrite."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertFileIndexOverwrite, cls).add_test_dimensions()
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

  def _impala_rows(self, tbl, where_sql):
    q = 'SELECT id, name FROM %s %s ORDER BY id' % (tbl, where_sql)
    return self.client.execute(q).data

  def _assert_file_indexes(self, tbl, index_type):
    rows = self.client.execute(
        'SELECT column_name, index_type, is_empty FROM %s.file_indexes '
        "WHERE column_name = 'id' ORDER BY column_name" % tbl).data
    expected = 'id\t%s\tfalse' % index_type
    assert rows and all(r == expected for r in rows), rows

  def _run_native_overwrite(self, unique_database, suffix, create_sql, seed_sql,
                            overwrite_sql, expected_sdk, old_predicate_rows,
                            new_predicate_rows):
    tbl = '%s.%s' % (unique_database, suffix)
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self.client.execute(create_sql % tbl)
      self.client.execute(seed_sql % tbl)
      assert self._impala_rows(tbl, 'WHERE id = 42') == old_predicate_rows
      self.client.execute(overwrite_sql % tbl)
      assert self._impala_rows(tbl, 'WHERE id = 42') == []
      assert self._impala_rows(tbl, 'WHERE id = 99') == new_predicate_rows
      location = self._get_table_location(tbl)
      assert self._sdk_rows(location) == sorted(expected_sdk)
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')
    return tbl

  def test_pinat_ow_file_index_bloom_whole(self, unique_database):
    """PINAT-OW-FILE-INDEX-BLOOM-WHOLE: bloom index after whole-table overwrite."""
    create = (
        "CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON "
        "TBLPROPERTIES ('file-index.bloom-filter.columns'='id')")
    tbl = self._run_native_overwrite(
        unique_database, 'ow_bloom_whole', create,
        "INSERT INTO %s VALUES (1, 'a'), (42, 'old'), (2, 'b')",
        "INSERT OVERWRITE %s VALUES (99, 'new')",
        ['id=99|name=new'],
        ['42\told'],
        ['99\tnew'])
    self._assert_file_indexes(tbl, 'bloom-filter')

  def test_pinat_ow_file_index_bloom_static(self, unique_database):
    """PINAT-OW-FILE-INDEX-BLOOM-STATIC: static partition overwrite keeps other parts."""
    create = (
        'CREATE TABLE %s (id INT, name STRING) PARTITIONED BY (dt STRING) '
        "STORED AS PAIMON TBLPROPERTIES ('file-index.bloom-filter.columns'='id')")
    tbl = '%s.ow_bloom_static' % unique_database
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self.client.execute(create % tbl)
      self.client.execute(
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(42, 'old', 'p1'), (1, 'keep', 'p2')" % tbl)
      assert self._impala_rows(tbl, "WHERE id = 42 AND dt = 'p1'") == ['42\told']
      self.client.execute(
          "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (99, 'new')" % tbl)
      assert self._impala_rows(tbl, "WHERE id = 42") == []
      assert self._impala_rows(tbl, "WHERE id = 99") == ['99\tnew']
      assert self._impala_rows(tbl, "WHERE id = 1") == ['1\tkeep']
      loc = self._get_table_location(tbl)
      assert self._sdk_rows(loc) == sorted([
          'id=1|name=keep|dt=p2',
          'id=99|name=new|dt=p1',
      ])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')
    self._assert_file_indexes(tbl, 'bloom-filter')

  def test_pinat_ow_file_index_bitmap_whole(self, unique_database):
    """PINAT-OW-FILE-INDEX-BITMAP-WHOLE: bitmap index after whole-table overwrite."""
    create = (
        "CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON "
        "TBLPROPERTIES ('file-index.bitmap.columns'='id')")
    tbl = self._run_native_overwrite(
        unique_database, 'ow_bitmap_whole', create,
        "INSERT INTO %s VALUES (42, 'old'), (2, 'b')",
        "INSERT OVERWRITE %s VALUES (99, 'new')",
        ['id=99|name=new'],
        ['42\told'],
        ['99\tnew'])
    self._assert_file_indexes(tbl, 'bitmap')

  def test_pinat_ow_file_index_bitmap_dynamic(self, unique_database):
    """PINAT-OW-FILE-INDEX-BITMAP-DYNAMIC: dynamic partition overwrite."""
    create = (
        'CREATE TABLE %s (id INT, name STRING) PARTITIONED BY (dt STRING) '
        "STORED AS PAIMON TBLPROPERTIES ('file-index.bitmap.columns'='id')")
    tbl = '%s.ow_bitmap_dynamic' % unique_database
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self.client.execute(create % tbl)
      self.client.execute(
          "INSERT INTO %s PARTITION (dt) VALUES "
          "(42, 'old', 'p1'), (3, 'c', 'p3')" % tbl)
      self.client.execute(
          "INSERT OVERWRITE %s PARTITION (dt) VALUES (99, 'new', 'p1')" % tbl)
      assert self._impala_rows(tbl, "WHERE id = 42") == []
      assert self._impala_rows(tbl, "WHERE id = 99") == ['99\tnew']
      assert self._impala_rows(tbl, "WHERE id = 3") == ['3\tc']
      loc = self._get_table_location(tbl)
      assert self._sdk_rows(loc) == sorted([
          'id=3|name=c|dt=p3',
          'id=99|name=new|dt=p1',
      ])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')
    self._assert_file_indexes(tbl, 'bitmap')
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

"""UPDATE, DELETE and MERGE on Paimon tables, checked against the Paimon SDK.

Each test changes a table with Impala and then reads the table path with Impala's
bundled Paimon runtime (PaimonSdkTableReaderMain), so the result is compared with
Paimon's own merge semantics and not only with what Impala reads back.
"""

from __future__ import absolute_import, division, print_function

import os
import subprocess

from six.moves.urllib.parse import urlparse
from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonDmlSdk(ImpalaTestSuite):

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonDmlSdk, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _sdk_rows(self, tbl):
    """Returns the sorted rows that the Paimon SDK reads from the table 'tbl'."""
    location = self._get_table_location(tbl)
    impala_home = os.environ['IMPALA_HOME']
    java_home = os.environ.get('JAVA_HOME')
    java_bin = os.path.join(java_home, 'bin', 'java') if java_home else 'java'
    classpath = os.environ.get('CLASSPATH', '')
    test_classes = os.path.join(impala_home, 'fe', 'target', 'test-classes')
    full_cp = test_classes + (':' + classpath if classpath else '')
    proc = subprocess.run(
        [java_bin, '-cp', full_cp,
         'org.apache.impala.util.paimon.PaimonSdkTableReaderMain', location],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
        check=False)
    assert proc.returncode == 0, (
        'PaimonSdkTableReaderMain failed (rc=%s)\nstdout:\n%s\nstderr:\n%s'
        % (proc.returncode, proc.stdout, proc.stderr))
    return sorted(ln for ln in proc.stdout.splitlines() if ln.strip())

  def _impala_rows(self, tbl, cols):
    """Returns the rows of 'tbl' as 'col=value|col=value' lines like the SDK helper."""
    names = [c.strip() for c in cols.split(',')]
    result = self.client.execute('select %s from %s' % (cols, tbl))
    rows = []
    for line in result.data:
      values = line.split('\t')
      rows.append('|'.join('%s=%s' % (n, v) for n, v in zip(names, values)))
    return sorted(rows)

  def _assert_rows(self, tbl, cols, expected):
    assert self._impala_rows(tbl, cols) == expected
    assert self._sdk_rows(tbl) == expected

  def test_dynamic_bucket_dml(self, unique_database):
    """UPDATE, DELETE and MERGE on a HASH_DYNAMIC (bucket = -1) primary-key table."""
    tbl = '%s.dyn' % unique_database
    src = '%s.dyn_src' % unique_database
    self.client.execute("create table %s (id int, name string, primary key(id)) "
        "stored as paimon tblproperties ('bucket'='-1')" % tbl)
    self.client.execute("create table %s (id int, name string) stored as parquet" % src)
    self.client.execute("insert into %s values (1,'a'),(2,'b'),(3,'c')" % tbl)
    self.client.execute("insert into %s values (4,'d'),(5,'e'),(6,'f')" % tbl)
    self._assert_rows(tbl, 'id, name',
        ['id=1|name=a', 'id=2|name=b', 'id=3|name=c', 'id=4|name=d', 'id=5|name=e',
         'id=6|name=f'])
    self.client.execute("update %s set name = upper(name) where id <= 2" % tbl)
    self._assert_rows(tbl, 'id, name',
        ['id=1|name=A', 'id=2|name=B', 'id=3|name=c', 'id=4|name=d', 'id=5|name=e',
         'id=6|name=f'])
    self.client.execute("delete from %s where id in (3, 6)" % tbl)
    self._assert_rows(tbl, 'id, name',
        ['id=1|name=A', 'id=2|name=B', 'id=4|name=d', 'id=5|name=e'])
    self.client.execute("insert into %s values (1,'x'),(4,'y'),(7,'z')" % src)
    self.client.execute(
        "merge into %s t using %s s on t.id = s.id "
        "when matched and s.id = 4 then delete "
        "when matched then update set name = s.name "
        "when not matched then insert values (s.id, s.name)" % (tbl, src))
    self._assert_rows(tbl, 'id, name',
        ['id=1|name=x', 'id=2|name=B', 'id=5|name=e', 'id=7|name=z'])

  def test_append_insert_only_merge(self, unique_database):
    """An insert-only MERGE on an append-only table adds the unmatched source rows."""
    tbl = '%s.app' % unique_database
    src = '%s.app_src' % unique_database
    self.client.execute("create table %s (id int, name string) stored as paimon" % tbl)
    self.client.execute("create table %s (id int, name string) stored as parquet" % src)
    self.client.execute("insert into %s values (1,'a'),(2,'b')" % tbl)
    self.client.execute(
        "insert into %s values (2,'B'),(2,'BB'),(3,'c'),(3,'cc')" % src)
    self.client.execute(
        "merge into %s t using %s s on t.id = s.id "
        "when not matched then insert values (s.id, s.name)" % (tbl, src))
    self._assert_rows(tbl, 'id, name',
        ['id=1|name=a', 'id=2|name=b', 'id=3|name=c', 'id=3|name=cc'])

  def test_append_copy_on_write(self, unique_database):
    """UPDATE and DELETE on an append-only table, with the rows read by the SDK. A
    partition that is not changed keeps its data files."""
    tbl = '%s.cow' % unique_database
    self.client.execute("create table %s (id int, name string) partitioned by "
        "(p string) stored as paimon" % tbl)
    self.client.execute(
        "insert into %s partition (p) values (1,'a','x'),(2,'b','x')" % tbl)
    self.client.execute(
        "insert into %s partition (p) values (3,'c','y'),(4,'d','y')" % tbl)
    files_y = self._data_files(tbl, 'p=y')
    self.client.execute("delete from %s where p = 'x' and id = 1" % tbl)
    self.client.execute("update %s set name = 'B' where p = 'x' and id = 2" % tbl)
    self._assert_rows(tbl, 'id, name, p',
        ['id=2|name=B|p=x', 'id=3|name=c|p=y', 'id=4|name=d|p=y'])
    assert self._data_files(tbl, 'p=y') == files_y
    # Deleting every row of the files leaves an empty partition and the other one.
    self.client.execute("delete from %s where p = 'x'" % tbl)
    self._assert_rows(tbl, 'id, name, p', ['id=3|name=c|p=y', 'id=4|name=d|p=y'])

  def _data_files(self, tbl, partition):
    """Returns the names of the data files in the partition directory of 'tbl'."""
    location = urlparse(self._get_table_location(tbl)).path
    out = self.filesystem_client.ls('%s/%s/bucket-0' % (location.rstrip('/'), partition))
    return sorted(f for f in out if 'data-' in f)

  def test_row_tracking_insert(self, unique_database):
    """The rows that the JNI and native writers insert into row-tracking tables are the
    rows the Paimon SDK reads."""
    for name, props in (
        ('rt', "'row-tracking.enabled'='true'"),
        ('de', "'row-tracking.enabled'='true','data-evolution.enabled'='true'")):
      tbl = '%s.%s' % (unique_database, name)
      self.client.execute("create table %s (id int, name string) stored as paimon "
          "tblproperties (%s)" % (tbl, props))
      self.client.execute("set paimon_write_type=jni")
      self.client.execute("insert into %s values (1,'a'),(2,'b')" % tbl)
      self.client.execute("set paimon_write_type=native")
      self.client.execute("insert into %s values (3,'c')" % tbl)
      self.client.execute("set paimon_write_type=auto")
      self._assert_rows(tbl, 'id, name', ['id=1|name=a', 'id=2|name=b', 'id=3|name=c'])

  def test_partial_update_delete(self, unique_database):
    """DELETE on a partial-update table that removes the record on delete."""
    tbl = '%s.pu' % unique_database
    self.client.execute("create table %s (id int, a string, b string, "
        "primary key(id)) stored as paimon tblproperties ('bucket'='2', "
        "'merge-engine'='partial-update', "
        "'partial-update.remove-record-on-delete'='true')" % tbl)
    self.client.execute("insert into %s values (1, 'a', NULL), (2, 'b', NULL)" % tbl)
    self.client.execute("insert into %s values (1, NULL, 'x'), (3, 'c', 'y')" % tbl)
    self._assert_rows(tbl, 'id, a, b',
        ['id=1|a=a|b=x', 'id=2|a=b|b=NULL', 'id=3|a=c|b=y'])
    self.client.execute("delete from %s where id in (1, 3)" % tbl)
    self._assert_rows(tbl, 'id, a, b', ['id=2|a=b|b=NULL'])
    # UPDATE would ignore NULL assignments of the partial-update merge function.
    result = self.execute_query_expect_failure(self.client,
        "update %s set a = 'z' where id = 2" % tbl)
    assert "merge engine 'partial-update' is not supported" in str(result)

  def test_aggregation_delete(self, unique_database):
    """DELETE on an aggregation table that removes the whole record on delete."""
    tbl = '%s.agg' % unique_database
    self.client.execute("create table %s (id int, v bigint, primary key(id)) "
        "stored as paimon tblproperties ('bucket'='2', "
        "'merge-engine'='aggregation', 'fields.v.aggregate-function'='sum', "
        "'aggregation.remove-record-on-delete'='true')" % tbl)
    self.client.execute("insert into %s values (1, 10), (2, 20)" % tbl)
    self.client.execute("insert into %s values (1, 5), (3, 30)" % tbl)
    self._assert_rows(tbl, 'id, v', ['id=1|v=15', 'id=2|v=20', 'id=3|v=30'])
    self.client.execute("delete from %s where id in (1, 3)" % tbl)
    self._assert_rows(tbl, 'id, v', ['id=2|v=20'])

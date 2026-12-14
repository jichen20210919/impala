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

"""Plan 08: full-compaction changelog emission on Impala INSERT (JNI pre-commit compact)."""

from __future__ import absolute_import, division, print_function

import os
import subprocess

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonInsertFullCompactionChangelog(ImpalaTestSuite):
  """PI-CHANGELOG-FULL-COMPACTION-* SDK and routing coverage beyond QueryTest."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertFullCompactionChangelog, cls).add_test_dimensions()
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

  def _changelog_snap_count(self, tbl):
    q = (
        "SELECT count(*) FROM %s.snapshots "
        "WHERE changelog_record_count IS NOT NULL "
        "AND changelog_record_count > 0" % tbl)
    return self.client.execute(q).data[0]

  def test_pi_changelog_full_compaction_auto(self, unique_database):
    """PI-CHANGELOG-FULL-COMPACTION-AUTO: delta-commits triggers JNI compact changelog."""
    tbl = '%s.cl_fc_auto' % unique_database
    self.client.execute(
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='2', 'changelog-producer'='full-compaction', "
        "'full-compaction.delta-commits'='1')" % tbl)
    self.client.execute("INSERT INTO %s VALUES (1, 'a')" % tbl)
    self.client.execute(
        "INSERT INTO %s VALUES (1, 'a2'), (2, 'b')" % tbl)
    location = self._get_table_location(tbl)
    assert self._sdk_rows(location) == ['id=1|name=a2', 'id=2|name=b']
    assert self._changelog_snap_count(tbl) == '2'

  def test_pi_changelog_full_compaction_no_delta_option(self, unique_database):
    """PI-CHANGELOG-FULL-COMPACTION-NO-DELTA-OPTION: no auto compact without delta commits."""
    tbl = '%s.cl_fc_no_delta' % unique_database
    self.client.execute(
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='2', 'changelog-producer'='full-compaction', "
        "'deletion-vectors.enabled'='false')" % tbl)
    self.client.execute("INSERT INTO %s VALUES (1, 'a')" % tbl)
    q = "SELECT coalesce(sum(changelog_record_count), 0) FROM %s.snapshots" % tbl
    assert self.client.execute(q).data[0] == '0'

  def test_pi_changelog_full_compaction_empty(self, unique_database):
    """PI-CHANGELOG-FULL-COMPACTION-EMPTY: empty INSERT does not fabricate compact snaps."""
    tbl = '%s.cl_fc_empty' % unique_database
    self.client.execute(
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ("
        "'bucket'='2', 'changelog-producer'='full-compaction', "
        "'full-compaction.delta-commits'='1')" % tbl)
    self.client.execute(
        "INSERT INTO %s SELECT id, name FROM "
        "(SELECT 1 AS id, 'x' AS name) empty_src WHERE 1 = 0" % tbl)
    q = "SELECT coalesce(sum(changelog_record_count), 0) FROM %s.snapshots" % tbl
    assert self.client.execute(q).data[0] == '0'
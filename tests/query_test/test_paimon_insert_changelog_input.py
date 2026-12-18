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

"""Plan 14: INSERT into primary key tables with changelog-producer=input."""

from __future__ import absolute_import, division, print_function

import os
import subprocess

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonInsertChangelogInput(ImpalaTestSuite):
  """PI-CHANGELOG-INPUT-* cross-checks the table rows with the Paimon Java SDK."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertChangelogInput, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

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
    assert proc.returncode == 0, 'SDK read failed: %s' % proc.stderr
    return sorted(ln for ln in proc.stdout.splitlines() if ln.strip())

  def _changelog_rows(self, tbl, upto):
    result = self.client.execute(
        "SELECT row__kind, id, name FROM %s FOR SYSTEM_VERSION BETWEEN 0 AND %d "
        "ORDER BY id, name" % (tbl, upto))
    return sorted(result.data)

  def test_pi_changelog_input_pk_sdk(self, unique_database):
    """PI-CHANGELOG-INPUT-SDK: the rows and the changelog match the SDK view."""
    tbl = '%s.cl_input_sdk' % unique_database
    self.client.execute(
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) STORED AS PAIMON "
        "TBLPROPERTIES ('bucket'='2', 'changelog-producer'='input')" % tbl)
    self.client.execute("INSERT INTO %s VALUES (1, 'a'), (2, 'b')" % tbl)
    self.client.execute("INSERT INTO %s VALUES (2, 'b2'), (3, 'c')" % tbl)
    location = self._get_table_location(tbl)
    assert self._sdk_rows(location) == ['id=1|name=a', 'id=2|name=b2', 'id=3|name=c']
    assert self._changelog_rows(tbl, 4) == [
        "+I\t1\ta", "+I\t2\tb", "+I\t2\tb2", "+I\t3\tc"]

  def test_pi_changelog_input_multiple_files_and_nulls(self, unique_database):
    """PI-CHANGELOG-INPUT-NULLS: several buckets and NULL values reach the changelog."""
    tbl = '%s.cl_input_nulls' % unique_database
    self.client.execute(
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) STORED AS PAIMON "
        "TBLPROPERTIES ('bucket'='4', 'changelog-producer'='input')" % tbl)
    self.client.execute(
        "INSERT INTO %s VALUES (1, 'a'), (2, NULL), (3, 'c'), (4, NULL), (5, 'e')" % tbl)
    location = self._get_table_location(tbl)
    assert self._sdk_rows(location) == [
        'id=1|name=a', 'id=2|name=NULL', 'id=3|name=c', 'id=4|name=NULL', 'id=5|name=e']
    result = self.client.execute(
        "SELECT count(*) FROM %s FOR SYSTEM_VERSION BETWEEN 0 AND 2 "
        "WHERE row__kind = '+I'" % tbl)
    assert result.data[0] == '5'

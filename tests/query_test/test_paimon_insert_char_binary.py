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

"""Plan 09: CHAR/BINARY INSERT + SELECT and SDK readback."""

from __future__ import absolute_import, division, print_function

import os
import subprocess

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonInsertCharBinary(ImpalaTestSuite):
  """PI-TYPE-BINARY / PI-TYPE-CHAR-BINARY SDK oracles."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertCharBinary, cls).add_test_dimensions()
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

  def test_pi_type_binary_sdk(self, unique_database):
    tbl = '%s.bin_sdk' % unique_database
    self.client.execute(
        'CREATE TABLE %s (id INT, b BINARY) STORED AS PAIMON' % tbl)
    self.client.execute(
        "INSERT INTO %s VALUES (1, CAST('bin' AS BINARY))" % tbl)
    assert self.client.execute(
        'SELECT id, length(b) FROM %s ORDER BY id' % tbl).data == ['1\t3']
    sdk = self._sdk_rows(self._get_table_location(tbl))
    assert len(sdk) == 1 and sdk[0].startswith('id=1|')

  def test_pi_type_char_binary_sdk(self, unique_database):
    tbl = '%s.char_bin_sdk' % unique_database
    self.client.execute(
        'CREATE TABLE %s (id INT, c CHAR(4), b BINARY) STORED AS PAIMON' % tbl)
    self.client.execute(
        "INSERT INTO %s VALUES (1, CAST('ab' AS CHAR(4)), CAST('xy' AS BINARY))"
        % tbl)
    assert self.client.execute(
        'SELECT id, length(c), length(b) FROM %s' % tbl).data == ['1\t2\t2']
    sdk = self._sdk_rows(self._get_table_location(tbl))
    assert len(sdk) == 1 and sdk[0].startswith('id=1|')
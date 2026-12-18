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

"""Plan 18 (phase 0): the schema written by CREATE TABLE with complex columns."""

from __future__ import absolute_import, division, print_function

import os
import subprocess

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonComplexCreate(ImpalaTestSuite):
  """PCC-SDK-* cross-checks the created schema with the Paimon Java SDK."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonComplexCreate, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _sdk_schema(self, table_location):
    impala_home = os.environ['IMPALA_HOME']
    java_home = os.environ.get('JAVA_HOME')
    java_bin = os.path.join(java_home, 'bin', 'java') if java_home else 'java'
    classpath = os.environ.get('CLASSPATH', '')
    test_classes = os.path.join(impala_home, 'fe', 'target', 'test-classes')
    full_cp = test_classes + (':' + classpath if classpath else '')
    cmd = [java_bin, '-cp', full_cp,
           'org.apache.impala.util.paimon.PaimonSdkSchemaMain', table_location]
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          universal_newlines=True, check=False)
    assert proc.returncode == 0, 'SDK schema read failed: %s' % proc.stderr
    return [ln for ln in proc.stdout.splitlines() if ln.strip()]

  def test_pcc_sdk_schema(self, unique_database):
    """PCC-SDK-SCHEMA: the Paimon SDK sees ARRAY/MAP/ROW column types."""
    tbl = '%s.pcc_sdk' % unique_database
    self.client.execute(
        "CREATE TABLE %s (id INT, arr ARRAY<STRING>, m MAP<STRING,INT>, "
        "s STRUCT<f1:STRING,f2:INT>, n ARRAY<STRUCT<a:INT,b:MAP<STRING,DECIMAL(10,2)>>>) "
        "STORED AS PAIMON" % tbl)
    location = self._get_table_location(tbl)
    schema = self._sdk_schema(location)
    assert schema == [
        'id:INT',
        'arr:ARRAY<STRING>',
        'm:MAP<STRING, INT>',
        's:ROW<`f1` STRING, `f2` INT>',
        'n:ARRAY<ROW<`a` INT, `b` MAP<STRING, DECIMAL(10, 2)>>>',
    ], schema

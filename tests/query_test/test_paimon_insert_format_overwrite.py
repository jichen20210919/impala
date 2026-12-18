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

"""Plan 22: NATIVE Parquet/ORC/Avro INSERT OVERWRITE with SDK row oracles."""

from __future__ import absolute_import, division, print_function

import os
import subprocess

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf


@SkipIf.not_hdfs
class TestPaimonInsertFormatOverwrite(ImpalaTestSuite):
  """PINAT-OW-FORMAT-* overwrite coverage."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertFormatOverwrite, cls).add_test_dimensions()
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

  def _run_native_overwrite(self, unique_database, suffix, create_sql, seed_sql,
                            overwrite_sql, expected_rows):
    tbl = '%s.%s' % (unique_database, suffix)
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self.client.execute(create_sql % tbl)
      self.client.execute(seed_sql % tbl)
      self.client.execute(overwrite_sql % tbl)
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')
    location = self._get_table_location(tbl)
    assert self._sdk_rows(location) == sorted(expected_rows)

  def test_pinat_ow_format_parquet_whole(self, unique_database):
    """PINAT-OW-FORMAT-PARQUET-WHOLE: default parquet append overwrite."""
    create = 'CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON'
    self._run_native_overwrite(
        unique_database, 'ow_fmt_parquet', create,
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b')",
        "INSERT OVERWRITE %s VALUES (9, 'z')",
        ['id=9|name=z'])

  def test_pinat_ow_format_avro_whole(self, unique_database):
    """PINAT-OW-FORMAT-AVRO-WHOLE: Avro table whole-table overwrite."""
    create = (
        "CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON "
        "TBLPROPERTIES ('file.format'='avro')")
    self._run_native_overwrite(
        unique_database, 'ow_fmt_avro', create,
        "INSERT INTO %s VALUES (1, 'a'), (2, 'b')",
        "INSERT OVERWRITE %s VALUES (7, 'avro')",
        ['id=7|name=avro'])

  def test_pinat_ow_format_orc_whole(self, unique_database):
    """PINAT-OW-FORMAT-ORC-WHOLE: ORC table whole-table overwrite."""
    create = (
        "CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON "
        "TBLPROPERTIES ('file.format'='orc')")
    self._run_native_overwrite(
        unique_database, 'ow_fmt_orc', create,
        "INSERT INTO %s VALUES (1, 'old'), (2, 'keep')",
        "INSERT OVERWRITE %s VALUES (9, 'new')",
        ['id=9|name=new'])

  def test_pinat_ow_format_orc_static(self, unique_database):
    """PINAT-OW-FORMAT-ORC-STATIC: static partition overwrite on ORC."""
    create = (
        'CREATE TABLE %s (id INT, name STRING) PARTITIONED BY (dt STRING) '
        "STORED AS PAIMON TBLPROPERTIES ('file.format'='orc')")
    tbl = '%s.ow_fmt_orc_static' % unique_database
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self.client.execute(create % tbl)
      self.client.execute(
          "INSERT INTO %s PARTITION (dt) VALUES (1, 'a', 'p1'), (2, 'b', 'p2')"
          % tbl)
      self.client.execute(
          "INSERT OVERWRITE %s PARTITION (dt='p1') VALUES (9, 'n')" % tbl)
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')
    assert self._sdk_rows(self._get_table_location(tbl)) == sorted([
        'id=9|name=n|dt=p1',
        'id=2|name=b|dt=p2',
    ])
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

"""Plan 10: TIMESTAMP_LTZ INSERT/OVERWRITE with SDK epoch-micros oracle."""

from __future__ import absolute_import, division, print_function

import os
import re
import subprocess
from datetime import datetime
from zoneinfo import ZoneInfo

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIf
from tests.util.filesystem_utils import get_fs_uri_scheme

UTC_MICROS_RE = re.compile(r'ts=utc_micros:(-?\d+)$')


@SkipIf.not_hdfs
class TestPaimonInsertTimestampLtz(ImpalaTestSuite):
  """PI-TYPE-TIMESTAMP-LTZ / PI-OW-TYPE-TIMESTAMP-LTZ via JNI writer."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertTimestampLtz, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _hdfs(self, *args):
    cmd = [os.path.join(os.environ['HADOOP_HOME'], 'bin', 'hdfs'), 'dfs'] + list(args)
    return subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          universal_newlines=True, check=False)

  @staticmethod
  def _hdfs_dfs_path(fs_path):
    if fs_path.startswith('hdfs://'):
      rest = fs_path[len('hdfs://'):]
      return '/' + rest.lstrip('/')
    return fs_path

  def _java_cp(self):
    impala_home = os.environ['IMPALA_HOME']
    java_home = os.environ.get('JAVA_HOME')
    java_bin = os.path.join(java_home, 'bin', 'java') if java_home else 'java'
    classpath = os.environ.get('CLASSPATH', '')
    test_classes = os.path.join(impala_home, 'fe', 'target', 'test-classes')
    full_cp = test_classes + (':' + classpath if classpath else '')
    return java_bin, full_cp

  def _sdk_create_ltz_table(self, unique_database, table_name):
    safe_db = unique_database.replace('`', '')
    paimon_db = safe_db.replace('.', '_')
    dfs_path = '/test-warehouse/paimon_ltz_insert/%s/%s' % (paimon_db, table_name)
    table_path = '%s://localhost:20500%s' % (get_fs_uri_scheme(), dfs_path)
    self._hdfs('-rm', '-r', '-f', dfs_path)
    mk = self._hdfs('-mkdir', '-p', dfs_path)
    assert mk.returncode == 0, mk.stderr
    java_bin, full_cp = self._java_cp()
    env = os.environ.copy()
    proc = subprocess.run(
        [java_bin, '-cp', full_cp,
         'org.apache.impala.util.paimon.PaimonSdkCreateLtzTableMain', table_path],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
        check=False, env=env)
    assert proc.returncode == 0, proc.stderr
    location = proc.stdout.strip().splitlines()[-1]
    tbl = '%s.%s' % (unique_database, table_name)
    self.client.execute('DROP TABLE IF EXISTS %s' % tbl)
    self.client.execute(
        'CREATE EXTERNAL TABLE %s STORED AS PAIMON LOCATION "%s"' % (tbl, location))
    return tbl, location

  def _sdk_rows(self, table_location):
    java_bin, full_cp = self._java_cp()
    proc = subprocess.run(
        [java_bin, '-cp', full_cp,
         'org.apache.impala.util.paimon.PaimonSdkTableReaderMain', table_location],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
        check=False)
    assert proc.returncode == 0, proc.stderr
    return sorted(ln for ln in proc.stdout.splitlines() if ln.strip())

  @staticmethod
  def _local_to_utc_micros(dt_text, tz_name):
    local = datetime.strptime(dt_text, '%Y-%m-%d %H:%M:%S')
    local = local.replace(tzinfo=ZoneInfo(tz_name))
    utc = local.astimezone(ZoneInfo('UTC'))
    return int(utc.timestamp() * 1000000)

  @staticmethod
  def _ts_micros_from_sdk_line(line):
    m = UTC_MICROS_RE.search(line)
    assert m, 'missing ts=utc_micros in %s' % line
    return int(m.group(1))

  def _insert_and_assert_sdk(self, tbl, location, tz_name, rows):
    self.client.execute("SET TIMEZONE='%s'" % tz_name)
    for row_id, ts_text in rows:
      self.client.execute(
          "INSERT INTO %s VALUES (%d, CAST('%s' AS TIMESTAMP))" % (tbl, row_id, ts_text))
    sdk = self._sdk_rows(location)
    assert len(sdk) == len(rows)
    for (row_id, ts_text), line in zip(rows, sdk):
      assert line.startswith('id=%d|' % row_id)
      expected = self._local_to_utc_micros(ts_text, tz_name)
      assert self._ts_micros_from_sdk_line(line) == expected

  def test_pi_type_timestamp_ltz_utc(self, unique_database):
    """PI-TYPE-TIMESTAMP-LTZ: session UTC maps local TIMESTAMP literal to UTC instant."""
    tbl, loc = self._sdk_create_ltz_table(unique_database, 'ts_ltz_utc')
    self._insert_and_assert_sdk(
        tbl, loc, 'UTC', [(1, '2026-01-01 00:00:00'), (2, '1970-01-01 00:00:01')])

  def test_pi_type_timestamp_ltz_shanghai(self, unique_database):
    """PI-TYPE-TIMESTAMP-LTZ: Asia/Shanghai session shifts stored UTC instant."""
    tbl, loc = self._sdk_create_ltz_table(unique_database, 'ts_ltz_cn')
    self._insert_and_assert_sdk(
        tbl, loc, 'Asia/Shanghai', [(1, '2026-01-01 08:00:00')])

  def test_pi_ow_type_timestamp_ltz(self, unique_database):
    """PI-OW-TYPE-TIMESTAMP-LTZ: overwrite replaces prior instant for one key."""
    tbl, loc = self._sdk_create_ltz_table(unique_database, 'ts_ltz_ow')
    self.client.execute("SET TIMEZONE='UTC'")
    self.client.execute(
        "INSERT INTO %s VALUES (1, CAST('2026-01-01 00:00:00' AS TIMESTAMP)), "
        "(2, CAST('2026-01-02 00:00:00' AS TIMESTAMP))" % tbl)
    self.client.execute(
        "INSERT OVERWRITE %s VALUES "
        "(1, CAST('2026-06-01 12:00:00' AS TIMESTAMP)), "
        "(2, CAST('2026-01-02 00:00:00' AS TIMESTAMP))" % tbl)
    sdk = self._sdk_rows(loc)
    assert len(sdk) == 2
    micros_by_id = {}
    for line in sdk:
      row_id = int(line.split('|', 1)[0].split('=')[1])
      micros_by_id[row_id] = self._ts_micros_from_sdk_line(line)
    assert micros_by_id[1] == self._local_to_utc_micros('2026-06-01 12:00:00', 'UTC')
    assert micros_by_id[2] == self._local_to_utc_micros('2026-01-02 00:00:00', 'UTC')

  def test_pinat_timestamp_ltz_native(self, unique_database):
    """PINAT-NATIVE-TIMESTAMP-LTZ: forced NATIVE shares the Arrow LTZ converter."""
    tbl, loc = self._sdk_create_ltz_table(unique_database, 'ts_ltz_native')
    self.client.execute('SET PAIMON_WRITE_TYPE=NATIVE')
    try:
      self._insert_and_assert_sdk(
          tbl, loc, 'UTC', [(1, '2026-01-01 12:00:00')])
    finally:
      self.client.execute('SET PAIMON_WRITE_TYPE=AUTO')
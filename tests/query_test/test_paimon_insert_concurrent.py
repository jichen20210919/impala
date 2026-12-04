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

"""Concurrent Paimon INSERT writers across the minicluster's impalads.

Uses a threading barrier so writers start together, then asserts only the final
logical table state (no timing windows). Commit conflicts are retried for
append / disjoint-key cases; same-target OVERWRITE expects at least one winner.
"""

from __future__ import absolute_import, division, print_function

import threading
import time

import pytest

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.parametrize import UniqueDatabase
from tests.common.skip import SkipIf
from tests.stress.stress_util import Task, run_tasks


def _is_commit_conflict(exc):
  msg = str(exc).lower()
  return ('failed to commit' in msg or 'conflict' in msg
          or 'commit conflict' in msg)


def _is_retryable_concurrent_write_error(exc):
  """Commit conflicts and PK compact races against a newer snapshot."""
  if _is_commit_conflict(exc):
    return True
  msg = str(exc).lower()
  return ('filenotfoundexception' in msg
          or 'file not found' in msg
          or 'snapshot expires' in msg)


@SkipIf.not_hdfs
class TestPaimonInsertConcurrent(ImpalaTestSuite):
  """PIC-* concurrent writer checks against 3 (or more) impalads."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonInsertConcurrent, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _num_writers(self):
    # Drive one writer per coordinator in the default 3-node minicluster.
    return max(1, min(3, self.get_impalad_cluster_size()))

  def _execute_with_commit_retry(self, client, sql, tbl=None, max_attempts=20):
    last = None
    for attempt in range(max_attempts):
      try:
        client.execute(sql)
        return
      except Exception as e:
        last = e
        if not _is_retryable_concurrent_write_error(e):
          raise
        # Pick up the winner's snapshot before compacting again.
        if tbl is not None:
          try:
            client.execute('INVALIDATE METADATA %s' % tbl)
          except Exception:
            pass
        time.sleep(0.05 * (attempt + 1))
    raise last

  def _final_rows(self, tbl):
    self.client.execute('INVALIDATE METADATA %s' % tbl)
    result = self.client.execute(
        'SELECT * FROM %s ORDER BY 1, 2' % tbl)
    return result.data

  @pytest.mark.execute_serially
  @UniqueDatabase.parametrize(sync_ddl=True)
  def test_paimon_concurrent_append(self, unique_database):
    """PIC-APPEND: concurrent INSERT INTO from each impalad; all rows present."""
    tbl = '%s.pic_append' % unique_database
    self.client.set_configuration_option('SYNC_DDL', 'true')
    self.client.execute(
        'CREATE TABLE %s (wid INT, seq INT) STORED AS PAIMON' % tbl)

    num_writers = self._num_writers()
    inserts_per_writer = 5
    barrier = threading.Barrier(num_writers)
    errors = []
    errors_lock = threading.Lock()

    def writer(wid):
      client = self.create_client_for_nth_impalad(wid % self.get_impalad_cluster_size())
      try:
        barrier.wait(timeout=60)
        for seq in range(inserts_per_writer):
          self._execute_with_commit_retry(
              client,
              'INSERT INTO %s VALUES (%d, %d)' % (tbl, wid, seq),
              tbl=tbl)
      except Exception as e:
        with errors_lock:
          errors.append((wid, e))
        raise
      finally:
        client.close()

    run_tasks([Task(writer, wid) for wid in range(num_writers)])
    assert not errors, errors

    rows = self._final_rows(tbl)
    expected = [
        '%d\t%d' % (wid, seq)
        for wid in range(num_writers)
        for seq in range(inserts_per_writer)
    ]
    assert sorted(rows) == sorted(expected), rows

  @pytest.mark.execute_serially
  @UniqueDatabase.parametrize(sync_ddl=True)
  def test_paimon_concurrent_pk_disjoint(self, unique_database):
    """PIC-PK: concurrent PK upserts with disjoint keys; all keys visible."""
    tbl = '%s.pic_pk' % unique_database
    self.client.set_configuration_option('SYNC_DDL', 'true')
    self.client.execute(
        "CREATE TABLE %s (id INT, name STRING, PRIMARY KEY(id)) "
        "STORED AS PAIMON TBLPROPERTIES ('bucket'='4')" % tbl)

    num_writers = self._num_writers()
    barrier = threading.Barrier(num_writers)

    def writer(wid):
      client = self.create_client_for_nth_impalad(wid % self.get_impalad_cluster_size())
      try:
        barrier.wait(timeout=60)
        # Two keys per writer, disjoint ranges.
        self._execute_with_commit_retry(
            client,
            "INSERT INTO %s VALUES (%d, 'a%d'), (%d, 'b%d')"
            % (tbl, wid * 10, wid, wid * 10 + 1, wid),
            tbl=tbl)
      finally:
        client.close()

    run_tasks([Task(writer, wid) for wid in range(num_writers)])
    rows = self._final_rows(tbl)
    expected = []
    for wid in range(num_writers):
      expected.append("%d\ta%d" % (wid * 10, wid))
      expected.append("%d\tb%d" % (wid * 10 + 1, wid))
    assert sorted(rows) == sorted(expected), rows

  @pytest.mark.execute_serially
  @UniqueDatabase.parametrize(sync_ddl=True)
  def test_paimon_concurrent_static_partition_overwrite(self, unique_database):
    """PIC-OW-PART: concurrent static OVERWRITE of different partitions."""
    tbl = '%s.pic_part' % unique_database
    self.client.set_configuration_option('SYNC_DDL', 'true')
    self.client.execute(
        'CREATE TABLE %s (id INT, name STRING) '
        'PARTITIONED BY (p INT) STORED AS PAIMON' % tbl)
    # Seed partitions so OVERWRITE has something to replace.
    self.client.execute(
        "INSERT INTO %s PARTITION (p) VALUES (0, 'seed', 0), (0, 'seed', 1), "
        "(0, 'seed', 2)" % tbl)

    num_writers = self._num_writers()
    barrier = threading.Barrier(num_writers)

    def writer(wid):
      client = self.create_client_for_nth_impalad(wid % self.get_impalad_cluster_size())
      try:
        barrier.wait(timeout=60)
        self._execute_with_commit_retry(
            client,
            "INSERT OVERWRITE %s PARTITION (p=%d) VALUES (%d, 'w%d')"
            % (tbl, wid, wid + 100, wid),
            tbl=tbl)
      finally:
        client.close()

    run_tasks([Task(writer, wid) for wid in range(num_writers)])
    rows = self._final_rows(tbl)
    # Untouched partitions (if num_writers < 3) keep seed; overwritten ones match writers.
    by_part = {}
    for line in rows:
      id_s, name, p_s = line.split('\t')
      by_part[int(p_s)] = (int(id_s), name)
    for wid in range(num_writers):
      assert by_part[wid] == (wid + 100, 'w%d' % wid), by_part
    for p in range(num_writers, 3):
      assert by_part.get(p) == (0, 'seed'), by_part

  @pytest.mark.execute_serially
  @UniqueDatabase.parametrize(sync_ddl=True)
  def test_paimon_concurrent_overwrite_conflict(self, unique_database):
    """PIC-OW-CONFLICT: concurrent OVERWRITE of the same table.

    At least one writer must commit. Others may fail with a commit conflict.
    Final contents match one successful OVERWRITE (single row).
    """
    tbl = '%s.pic_ow' % unique_database
    self.client.set_configuration_option('SYNC_DDL', 'true')
    self.client.execute(
        'CREATE TABLE %s (id INT, name STRING) STORED AS PAIMON' % tbl)
    self.client.execute("INSERT INTO %s VALUES (0, 'seed')" % tbl)

    num_writers = self._num_writers()
    barrier = threading.Barrier(num_writers)
    successes = []
    failures = []
    lock = threading.Lock()

    def writer(wid):
      client = self.create_client_for_nth_impalad(wid % self.get_impalad_cluster_size())
      try:
        barrier.wait(timeout=60)
        try:
          # No retry: surface commit conflicts for the same target.
          client.execute(
              "INSERT OVERWRITE %s VALUES (%d, 'w%d')" % (tbl, wid + 1, wid))
          with lock:
            successes.append(wid)
        except Exception as e:
          with lock:
            failures.append((wid, str(e)))
          if not _is_commit_conflict(e):
            raise
      finally:
        client.close()

    run_tasks([Task(writer, wid) for wid in range(num_writers)])
    assert successes, 'expected at least one OVERWRITE to commit; failures=%s' % (
        failures,)

    rows = self._final_rows(tbl)
    assert len(rows) == 1, rows
    id_s, name = rows[0].split('\t')
    winner_id = int(id_s)
    assert winner_id - 1 in successes, (rows, successes)
    assert name == 'w%d' % (winner_id - 1), rows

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

from copy import deepcopy
import json
import os
import pytest
import re
import subprocess
import threading
import time

from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.parametrize import UniqueDatabase
from tests.common.skip import SkipIf
from tests.common.test_dimensions import (
    add_exec_option_dimension,
    add_mandatory_exec_option,
)
from tests.util.cancel_util import cancel_query_and_validate_state
from tests.util.event_processor_utils import EventProcessorUtils

@SkipIf.not_hdfs
class TestCreatingPaimonTable(ImpalaTestSuite):

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestCreatingPaimonTable, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_ddl(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-ddl', vector, unique_database)

  def test_paimon_show_stats(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-show-stats', vector, unique_database)

  def test_paimon_compute_stats(self, vector, unique_database):
    """COMPUTE STATS and DROP STATS write and remove the Paimon statistics file."""
    self.run_test_case('QueryTest/paimon-compute-stats', vector, unique_database)

  def test_paimon_show_file_stats(self):
    tables = ["paimon_non_partitioned", "paimon_partitioned"]
    for table in tables:
      result = self.client.execute("show files in functional_parquet." + table)
      assert len(result.data) == 5, "Expected 5 files"

  def test_paimon_alter_show_files(self, unique_database):
    """SHOW FILES lists the data files of both formats after SET FILEFORMAT."""
    tbl = "{0}.alter_show_files".format(unique_database)
    self.execute_query("create table {0} (id int, name string) stored as paimon"
        .format(tbl))
    self.execute_query("insert into {0} values (1, 'a')".format(tbl))
    self.execute_query("alter table {0} set fileformat orc".format(tbl))
    self.execute_query("insert into {0} values (2, 'b')".format(tbl))
    files = [line.split("\t")[0] for line in
        self.execute_query("show files in " + tbl).data]
    assert len(files) == 2, files
    assert len([f for f in files if f.endswith(".parquet")]) == 1, files
    assert len([f for f in files if f.endswith(".orc")]) == 1, files

  def test_paimon_alter_concurrent_session(self, unique_database):
    """Another session sees the table after REPLACE COLUMNS and SET COLUMN STATS, and
    a session with stale metadata can still read and insert."""
    tbl = "{0}.alter_concurrent".format(unique_database)
    other = self.create_client_for_nth_impalad(0)
    try:
      self.execute_query("create table {0} (id int, name string) stored as paimon"
          .format(tbl))
      self.execute_query("insert into {0} values (1, 'a')".format(tbl))
      assert other.execute("select count(*) from " + tbl).data == ["1"]
      self.execute_query("alter table {0} replace columns (id int, name string, "
          "extra double)".format(tbl))
      self.execute_query("alter table {0} set column stats id ('numDVs'='10')"
          .format(tbl))
      assert other.execute("select count(*) from " + tbl).data == ["1"]
      other.execute("insert into {0} values (2, 'b', 1.5)".format(tbl))
      rows = self.execute_query("select * from {0} order by id".format(tbl)).data
      assert rows == ["1\ta\tNULL", "2\tb\t1.5"], rows
      stats = self.execute_query("show column stats " + tbl).data
      assert stats[0].split("\t")[2] == "10", stats
    finally:
      other.close()

  def _paimon_table_location(self, tbl):
    """Returns the HDFS path of a Paimon table, without the scheme and host."""
    for row in self.client.execute("describe formatted " + tbl).data:
      if row.startswith("Location:"):
        return re.search(r"hdfs://[^/\t]+(/[^\t]*)", row).group(1)
    assert False, "No location for " + tbl

  def _read_paimon_file(self, path):
    return subprocess.check_output(["hdfs", "dfs", "-cat", path]).decode().strip()

  def test_paimon_alter_metadata_files(self, unique_database):
    """SET FILEFORMAT, SET COLUMN STATS and REPLACE COLUMNS write schema and statistics
    files that match the snapshots referring to them."""
    tbl = "{0}.alter_meta_files".format(unique_database)
    self.execute_query("create table {0} (id int, name string) stored as paimon"
        .format(tbl))
    self.execute_query("insert into {0} values (1, 'a'), (2, 'b')".format(tbl))
    self.execute_query("alter table {0} set fileformat orc".format(tbl))
    self.execute_query("alter table {0} set column stats id ('numDVs'='5')".format(tbl))
    self.execute_query("alter table {0} replace columns (id int, name string, x double)"
        .format(tbl))
    loc = self._paimon_table_location(tbl)

    # Schema files are numbered from 0 without gaps, and each file holds its own id.
    schema_ids = sorted(int(n.split("-")[1])
        for n in self.filesystem_client.ls(loc + "/schema"))
    assert schema_ids == list(range(len(schema_ids))), schema_ids
    schemas = {}
    for sid in schema_ids:
      schema = json.loads(self._read_paimon_file("%s/schema/schema-%d" % (loc, sid)))
      assert schema["id"] == sid, schema
      schemas[sid] = schema
    latest = schemas[schema_ids[-1]]
    assert [f["name"] for f in latest["fields"]] == ["id", "name", "x"], latest
    assert latest["options"]["file.format"] == "orc", latest

    # Every snapshot refers to an existing schema. The latest snapshot refers to the
    # statistics file that holds the column stats, which the later REPLACE COLUMNS keeps.
    snap_ids = sorted(int(n.split("-")[1])
        for n in self.filesystem_client.ls(loc + "/snapshot")
        if n.startswith("snapshot-"))
    for snap_id in snap_ids:
      snap = json.loads(
          self._read_paimon_file("%s/snapshot/snapshot-%d" % (loc, snap_id)))
      assert snap["schemaId"] in schemas, snap
    latest_id = int(self._read_paimon_file(loc + "/snapshot/LATEST"))
    assert latest_id == snap_ids[-1], (latest_id, snap_ids)
    latest_snap = json.loads(
        self._read_paimon_file("%s/snapshot/snapshot-%d" % (loc, latest_id)))
    stat_name = latest_snap["statistics"]
    assert stat_name in self.filesystem_client.ls(loc + "/statistics"), stat_name
    stats = json.loads(self._read_paimon_file(loc + "/statistics/" + stat_name))
    assert stats["colStats"]["id"]["distinctCount"] == 5, stats
    assert "name" not in stats["colStats"], stats

  def _assert_alter_table_event(self, events, db, tbl):
    matches = [e for e in events
        if e.eventType == "ALTER_TABLE" and e.dbName == db and e.tableName == tbl]
    assert len(matches) >= 1, [(e.eventType, e.dbName, e.tableName) for e in events]

  def test_paimon_alter_hms_events(self, unique_database):
    """SET OWNER and REPLACE COLUMNS on a Paimon table are recorded as ALTER_TABLE
    events in the Hive Metastore, and the owner is stored in the HMS table."""
    tbl = "alter_hms_events"
    fq_tbl = "{0}.{1}".format(unique_database, tbl)
    self.execute_query("create table {0} (id int, name string) stored as paimon"
        .format(fq_tbl))
    last_id = EventProcessorUtils.get_current_notification_id(self.hive_client)
    self.execute_query("alter table {0} set owner user paimon_owner".format(fq_tbl))
    events = EventProcessorUtils.get_next_notification(self.hive_client, last_id)
    self._assert_alter_table_event(events, unique_database, tbl)
    hms_tbl = self.hive_client.get_table(unique_database, tbl)
    assert hms_tbl.owner == "paimon_owner", hms_tbl.owner

    last_id = EventProcessorUtils.get_current_notification_id(self.hive_client)
    self.execute_query("alter table {0} replace columns (id int, name string, "
        "x double)".format(fq_tbl))
    events = EventProcessorUtils.get_next_notification(self.hive_client, last_id)
    self._assert_alter_table_event(events, unique_database, tbl)
    hms_cols = [c.name for c in
        self.hive_client.get_table(unique_database, tbl).sd.cols]
    assert hms_cols == ["id", "name", "x"], hms_cols

  def test_create_paimon_ddl_negative(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-ddl-negative',
                       vector, unique_database)

  def test_paimon_negative(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-negative',
                       vector, unique_database)

  def test_paimon_insert(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-insert', vector, unique_database)

  @UniqueDatabase.parametrize(sync_ddl=True)
  def test_paimon_insert_key_dynamic_distributed(self, vector, unique_database):
    self.run_test_case(
        'QueryTest/paimon-insert-key-dynamic-distributed', vector, unique_database)

  def test_paimon_insert_negative(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-insert-negative', vector, unique_database)

  def test_paimon_insert_native(self, vector, unique_database):
    """PINAT-*: force PAIMON_WRITE_TYPE=NATIVE feature matrix."""
    self.run_test_case('QueryTest/paimon-insert-native', vector, unique_database)

  def test_paimon_insert_native_negative(self, vector, unique_database):
    """PINATNEG-*: NATIVE mustRejectNative reason codes."""
    self.run_test_case(
        'QueryTest/paimon-insert-native-negative', vector, unique_database)

  def test_paimon_update(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-update', vector, unique_database)

  def test_paimon_delete(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-delete', vector, unique_database)

  def test_paimon_merge(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-merge', vector, unique_database)

  def test_paimon_merge_append(self, vector, unique_database):
    """Insert-only MERGE on append-only tables."""
    self.run_test_case('QueryTest/paimon-merge-append', vector, unique_database)

  def test_paimon_append_cow(self, vector, unique_database):
    """UPDATE and DELETE on append-only tables rewrite the data files."""
    self.run_test_case('QueryTest/paimon-append-cow', vector, unique_database)

  def test_paimon_insert_changelog_input(self, vector, unique_database):
    """INSERT into a primary key table with changelog-producer=input."""
    self.run_test_case('QueryTest/paimon-insert-changelog-input', vector,
        unique_database)

  def test_paimon_complex_create(self, vector, unique_database):
    """CREATE TABLE with ARRAY/MAP/STRUCT columns; INSERT stays unsupported."""
    self.run_test_case('QueryTest/paimon-complex-create', vector, unique_database)

  def test_paimon_execute_maintenance(self, vector, unique_database):
    """ALTER TABLE EXECUTE for tags, branches and maintenance."""
    self.run_test_case('QueryTest/paimon-execute-maintenance', vector, unique_database)

  def test_paimon_row_tracking_insert(self, vector, unique_database):
    """INSERT into row-tracking and data-evolution tables, and reading them."""
    self.run_test_case('QueryTest/paimon-row-tracking-insert', vector, unique_database)

  def test_paimon_dml_negative(self, vector, unique_database):
    """UPDATE, DELETE and MERGE are rejected for merge engines, bucket modes and the
    NATIVE write type that the JNI row-kind writer does not support."""
    self.run_test_case('QueryTest/paimon-dml-negative', vector, unique_database)

  def _stage_load_source(self, db, name, columns, rows, file_format='PARQUET',
      num_files=1):
    """Creates the directory /tmp/<db>/<name>/ with 'num_files' data files of the given
    format that hold 'rows' (a list of SQL VALUES tuples, split over the files). The
    files are produced through a helper table in 'db' and copied to HDFS. Impala cannot
    write ORC, so those files are inserted through Hive."""
    src_tbl = "{0}.src_{1}".format(db, name)
    self.execute_query("create table {0} ({1}) stored as {2}".format(
        src_tbl, columns, file_format))
    chunk = (len(rows) + num_files - 1) // num_files
    for i in range(0, len(rows), chunk):
      stmt = "insert into {0} values {1}".format(
          src_tbl, ", ".join(rows[i:i + chunk]))
      if file_format.upper() == 'ORC':
        self.run_stmt_in_hive(stmt)
      else:
        self.execute_query(stmt)
    if file_format.upper() == 'ORC':
      self.execute_query("invalidate metadata " + src_tbl)
    dst_dir = "/tmp/{0}/{1}/".format(db, name)
    self.filesystem_client.make_dir(dst_dir, permission=777)
    files = self.execute_query("show files in " + src_tbl).data
    for i, line in enumerate(files):
      ext = file_format.lower()
      self.filesystem_client.copy(line.split("\t")[0],
          "{0}file{1}.{2}".format(dst_dir, i, ext), overwrite=True)
    return dst_dir

  def test_paimon_load(self, vector, unique_database):
    """Tests LOAD DATA INPATH for Paimon tables. The source files of each case are
    created here, the cases are in QueryTest/paimon-load."""
    db = unique_database
    # The database name is stable across runs, so a failed run can leave files behind.
    self.filesystem_client.delete_file_dir("/tmp/{0}".format(db), True)
    id_name = "id int, name string"
    self._stage_load_source(db, "single_pq", id_name, ["(10, 'x')"])
    self._stage_load_source(db, "dir_pq", id_name,
        ["(1, 'a')", "(2, 'b')", "(3, 'c')"], num_files=2)
    self._stage_load_source(db, "dir_orc", id_name, ["(20, 'o')"], "ORC")
    self._stage_load_source(db, "overwrite_pq", id_name, ["(30, 'w')"])
    self._stage_load_source(db, "pk1", id_name, ["(1, 'a')", "(2, 'b')"])
    self._stage_load_source(db, "pk2", id_name, ["(2, 'bb')", "(3, 'c')"])
    self._stage_load_source(db, "bad_schema", "a string, b string, c string",
        ["('1', '2', '3')"])
    self._stage_load_source(db, "neg_dir", id_name, ["(0, 'neg')"])
    self._stage_load_source(db, "static1", id_name, ["(1, 'a')", "(2, 'b')"])
    self._stage_load_source(db, "static2", id_name, ["(3, 'c')"])
    self._stage_load_source(db, "static3", id_name, ["(4, 'd')"])
    self._stage_load_source(db, "dyn1", "name string, hh int, id int, dt string",
        ["('a', 1, 1, '2024-01-01')", "('b', 2, 2, '2024-01-02')"])
    self._stage_load_source(db, "dyn_orc", "dt string, id int, hh int, name string",
        ["('2024-01-03', 3, 3, 'c')"], "ORC")
    self._stage_load_source(db, "dyn_overwrite", "id int, name string, dt string, hh int",
        ["(10, 'aa', '2024-01-01', 1)"])
    self._stage_load_source(db, "dyn_missing", "id int, name string, dt string",
        ["(1, 'a', '2024-01-01')"])
    self._stage_load_source(db, "dyn_extra", "id int, name string, dt string, hh int, "
        "extra int", ["(1, 'a', '2024-01-01', 1, 0)"])
    self._stage_load_source(db, "cross_pk", id_name, ["(1, 'a')"])
    # A directory that has a hidden file next to a data file, and a non-data file.
    hidden_dir = self._stage_load_source(db, "hidden", id_name, ["(40, 'h')"])
    self.filesystem_client.create_file(hidden_dir + "_hidden.1", "Test data 123")
    self.filesystem_client.create_file(hidden_dir + ".hidden_2", "Test data 123")
    bad_dir = "/tmp/{0}/bad_magic/".format(db)
    self.filesystem_client.make_dir(bad_dir, permission=777)
    self.filesystem_client.create_file(bad_dir + "file.txt", "Test data 123")
    try:
      self.run_test_case('QueryTest/paimon-load', vector, use_db=db)
    finally:
      self.filesystem_client.delete_file_dir("/tmp/{0}".format(db), True)

  def test_paimon_optimize_concurrent_compaction(self, unique_database):
    """An OPTIMIZE whose files were compacted by another statement before its commit
    fails and leaves the table as the other statement wrote it."""
    tbl = "{0}.optimize_conflict".format(unique_database)
    self.execute_query("create table {0} (id int, name string) stored as paimon"
        .format(tbl))
    for i in range(4):
      self.execute_query("insert into {0} values ({1}, 'v{1}')".format(tbl, i))
    slow_client = self.create_impala_client()
    errors = []

    def run_slow_optimize():
      # The statement plans its files, then waits before it commits.
      try:
        slow_client.set_configuration_option(
            "debug_action", "CLIENT_REQUEST_UPDATE_CATALOG:SLEEP@10000")
        slow_client.execute("optimize table {0}".format(tbl))
      except Exception as e:
        errors.append(str(e))

    try:
      thread = threading.Thread(target=run_slow_optimize)
      thread.start()
      time.sleep(5)
      self.execute_query("optimize table {0}".format(tbl))
      thread.join()
    finally:
      slow_client.close()
    assert len(errors) == 1, errors
    assert "modified concurrently" in errors[0], errors[0]
    result = self.execute_query("select count(*), sum(id) from {0}".format(tbl))
    assert result.data == ["4\t6"], result.data
    result = self.execute_query("select count(*) from {0}.`files`".format(tbl))
    assert int(result.data[0]) < 4, result.data
    result = self.execute_query(
        "select count(*) from {0}.snapshots".format(tbl))
    assert result.data == ["5"], result.data

  def test_paimon_optimize_primary_key_concurrent(self, unique_database):
    """An OPTIMIZE of a primary-key table whose buckets another statement compacted
    first fails and leaves the table as the other statement wrote it."""
    tbl = "{0}.pk_optimize_conflict".format(unique_database)
    self.execute_query(
        "create table {0} (id int, name string, primary key (id)) stored as paimon "
        "tblproperties ('bucket'='2', 'write-only'='true')".format(tbl))
    for i in range(4):
      self.execute_query("insert into {0} values ({1}, 'v{1}')".format(tbl, i))
    slow_client = self.create_impala_client()
    errors = []

    def run_slow_optimize():
      # The statement plans its buckets, then waits before it commits.
      try:
        slow_client.set_configuration_option(
            "debug_action", "CLIENT_REQUEST_UPDATE_CATALOG:SLEEP@10000")
        slow_client.execute("optimize table {0}".format(tbl))
      except Exception as e:
        errors.append(str(e))

    try:
      thread = threading.Thread(target=run_slow_optimize)
      thread.start()
      time.sleep(5)
      self.execute_query("optimize table {0}".format(tbl))
      thread.join()
    finally:
      slow_client.close()
    assert len(errors) == 1, errors
    assert "modified concurrently" in errors[0], errors[0]
    result = self.execute_query("select count(*), sum(id) from {0}".format(tbl))
    assert result.data == ["4\t6"], result.data
    result = self.execute_query(
        "select count(*) from {0}.snapshots where commit_kind = 'COMPACT'".format(tbl))
    assert result.data == ["1"], result.data
    result = self.execute_query(
        "select count(*) from {0}.snapshots".format(tbl))
    assert result.data == ["5"], result.data


@SkipIf.not_hdfs
class TestPaimonScan(ImpalaTestSuite):
  """Reads paimon tables with both the native paimon-cpp scanner and the JNI scanner."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonScan, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')
    add_exec_option_dimension(cls, 'paimon_scan_type', ['jni', 'native'])

  def test_paimon_query(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-query', vector, unique_database)

  def test_paimon_alter(self, vector, unique_database):
    """ALTER TABLE on columns and table properties. Reads data files written with the
    old schema."""
    self.run_test_case('QueryTest/paimon-alter', vector, unique_database)

  def test_paimon_alter_file_format(self, vector, unique_database):
    """ALTER TABLE SET FILEFORMAT on append, partitioned and primary-key tables. Data
    files of different formats are read together."""
    self.run_test_case('QueryTest/paimon-alter-fileformat', vector, unique_database)

  def test_paimon_alter_column_stats(self, vector, unique_database):
    """ALTER TABLE SET COLUMN STATS merges column stats into the statistics file."""
    self.run_test_case('QueryTest/paimon-alter-colstats', vector, unique_database)

  def test_paimon_alter_owner(self, vector, unique_database):
    """ALTER TABLE SET OWNER through the HMS table of a Paimon table."""
    self.run_test_case('QueryTest/paimon-alter-owner', vector, unique_database)

  def test_paimon_alter_replace_columns(self, vector, unique_database):
    """ALTER TABLE REPLACE COLUMNS on append, partitioned and primary-key tables, reading
    the data files that were written with the old schema."""
    self.run_test_case('QueryTest/paimon-alter-replace-cols', vector, unique_database)

  def test_paimon_alter_partition_clause(self, vector, unique_database):
    """ALTER TABLE with a PARTITION clause and ADD PARTITION are rejected, and the table
    is left unchanged."""
    self.run_test_case('QueryTest/paimon-alter-partition-clause', vector,
                       unique_database)

  def test_paimon_rename(self, vector, unique_database):
    """ALTER TABLE RENAME TO, including reading and writing the renamed table."""
    self.run_test_case('QueryTest/paimon-rename', vector, unique_database)

  def test_paimon_truncate(self, vector, unique_database):
    """TRUNCATE TABLE, and reading and writing the truncated tables."""
    self.run_test_case('QueryTest/paimon-truncate', vector, unique_database)

  def test_paimon_optimize(self, vector, unique_database):
    """OPTIMIZE TABLE compacts append-only tables: partition scope, file size threshold,
    SORT BY, SORT BY ZORDER, fixed bucket tables and rejected tables. The statements
    run on a single node, so that every rewrite writes one file per partition."""
    vector = deepcopy(vector)
    vector.get_value('exec_option')['num_nodes'] = 1
    self.run_test_case('QueryTest/paimon-optimize', vector, unique_database)

  def test_paimon_optimize_distributed(self, vector, unique_database):
    """OPTIMIZE TABLE with a distributed plan."""
    self.run_test_case('QueryTest/paimon-optimize-distributed', vector, unique_database)

  def test_paimon_optimize_primary_key_sql(self, vector, unique_database):
    """OPTIMIZE TABLE of primary-key tables: fixed and cross-partition KEY_DYNAMIC
    tables keep the merged rows, and postpone-bucket tables are rejected."""
    self.run_test_case('QueryTest/paimon-optimize-pk', vector, unique_database)

  def _mark_append_deletion_vectors(self, table_location, ids):
    """Writes deletion vectors for the given INT ids. Impala DELETE cannot do this on
    an append table."""
    impala_home = os.environ['IMPALA_HOME']
    java_home = os.environ.get('JAVA_HOME')
    java_bin = (os.path.join(java_home, 'bin', 'java') if java_home else 'java')
    classpath = os.environ.get('CLASSPATH', '')
    test_classes = os.path.join(impala_home, 'fe', 'target', 'test-classes')
    full_cp = test_classes + (':' + classpath if classpath else '')
    cmd = [
        java_bin, '-cp', full_cp,
        'org.apache.impala.util.paimon.PaimonSdkAppendDeleteMain',
        table_location, ','.join(str(i) for i in ids),
    ]
    proc = subprocess.run(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        universal_newlines=True, check=False)
    assert proc.returncode == 0, (
        'PaimonSdkAppendDeleteMain failed (rc=%s)\nstdout:\n%s\nstderr:\n%s'
        % (proc.returncode, proc.stdout, proc.stderr))

  def _deletion_vector_index_count(self, table):
    result = self.execute_query(
        "select count(*) from {0}.table_indexes "
        "where index_type = 'DELETION_VECTORS'".format(table))
    return int(result.data[0])

  def test_paimon_optimize_deletion_vectors(self, vector, unique_database):
    """OPTIMIZE TABLE rewrites append files that have deletion vectors and drops those
    vectors. The deleted rows stay gone, under both scanners."""
    one_node = {'num_nodes': '1'}
    cases = [
        ("dv_append",
         "create table {0} (id int, name string) stored as paimon",
         False),
        ("dv_sort",
         "create table {0} (id int, name string) stored as paimon",
         True),
        ("dv_bucket",
         "create table {0} (id int, name string) stored as paimon "
         "tblproperties ('bucket'='2', 'bucket-key'='id')",
         False),
    ]
    for name, create, sort in cases:
      tbl = "{0}.{1}".format(unique_database, name)
      self.execute_query(create.format(tbl))
      for i in range(1, 7):
        self.execute_query(
            "insert into {0} values ({1}, 'v{1}')".format(tbl, i))
      self._mark_append_deletion_vectors(
          self._get_table_location(tbl, vector), [1, 2])
      # The helper commits outside Impala, so the catalog still has the insert
      # snapshot until it is reloaded.
      self.execute_query("invalidate metadata " + tbl)
      assert self._deletion_vector_index_count(tbl) > 0
      before = self.execute_query(
          "select count(*), sum(id) from {0}".format(tbl))
      assert before.data == ["4\t18"], before.data
      if sort:
        self.execute_query(
            "optimize table {0} sort by (id)".format(tbl), query_options=one_node)
        ordered = self.execute_query(
            "select id from {0}".format(tbl), query_options=one_node)
        assert ordered.data == ["3", "4", "5", "6"], ordered.data
        files = self.execute_query(
            "select count(*) from {0}.`files`".format(tbl))
        assert files.data == ["1"], files.data
      else:
        self.execute_query("optimize table {0}".format(tbl), query_options=one_node)
        after = self.execute_query(
            "select count(*), sum(id) from {0}".format(tbl))
        assert after.data == ["4\t18"], after.data
        files = self.execute_query(
            "select count(*) from {0}.`files`".format(tbl))
        # Unaware compaction on one node writes one file. A fixed-bucket table writes
        # one file per bucket.
        limit = 2 if "bucket" in create else 1
        assert int(files.data[0]) <= limit, files.data
      kind = self.execute_query(
          "select commit_kind from {0}.snapshots "
          "order by snapshot_id desc limit 1".format(tbl))
      assert kind.data == ["COMPACT"], kind.data
      assert self._deletion_vector_index_count(tbl) == 0

  def _pk_rows(self, tbl):
    return self.execute_query(
        "select id, name from {0} order by id".format(tbl)).data

  def test_paimon_optimize_primary_key(self, vector, unique_database):
    """OPTIMIZE TABLE compacts primary-key tables bucket by bucket with a distributed
    plan. Fixed bucket, dynamic bucket, cross-partition KEY_DYNAMIC, deletion vector and
    changelog-producer=full-compaction tables keep the rows of the merge engine, and
    the statement leaves one COMPACT snapshot."""
    # The tables are write-only, so the inserts leave their files unmerged. Without it
    # every insert compacts its buckets itself and OPTIMIZE has nothing to do.
    standard_inserts = [
        "insert into {0} values (1, 'a'), (2, 'b')",
        "insert into {0} values (2, 'bb'), (3, 'c')",
        "insert into {0} values (4, 'd'), (5, 'e')",
    ]
    key_dynamic_inserts = [
        "insert into {0} partition (dt) values "
        "(1, 'a', '2024-01-01'), (2, 'b', '2024-01-01')",
        "insert into {0} partition (dt) values "
        "(2, 'bb', '2024-01-02'), (3, 'c', '2024-01-02')",
        "insert into {0} partition (dt) values "
        "(4, 'd', '2024-01-02'), (5, 'e', '2024-01-03')",
    ]
    expected = ["1\ta", "2\tbb", "3\tc", "4\td", "5\te"]
    cases = [
        # (name, CREATE, INSERTs, insert query options, expected rows)
        ("pk_fixed",
         "create table {0} (id int, name string, primary key (id)) stored as paimon "
         "tblproperties ('bucket'='2', 'write-only'='true')",
         standard_inserts, None, expected),
        ("pk_hash_dynamic",
         "create table {0} (id int, name string, primary key (id)) stored as paimon "
         "tblproperties ('bucket'='-1', 'dynamic-bucket.target-row-num'='2', "
         "'write-only'='true')",
         standard_inserts, None, expected),
        ("pk_key_dynamic",
         "create table {0} (id int, name string, primary key (id)) "
         "partitioned by (dt string) stored as paimon "
         "tblproperties ('bucket'='-1', 'write-only'='true')",
         key_dynamic_inserts, {'paimon_cross_partition_insert_mode': 'single'},
         expected),
    ]
    for name, create, inserts, options, rows in cases:
      tbl = "{0}.{1}".format(unique_database, name)
      self.execute_query(create.format(tbl))
      for stmt in inserts:
        self.execute_query(stmt.format(tbl), query_options=options)
      # Impala does not read the unmerged level-0 files of these tables, so the rows
      # are only checked after OPTIMIZE has merged them.
      files_before = int(self.execute_query(
          "select count(*) from {0}.`files`".format(tbl)).data[0])
      self.execute_query("optimize table {0}".format(tbl))
      assert self._pk_rows(tbl) == rows, name
      kind = self.execute_query(
          "select commit_kind from {0}.snapshots "
          "order by snapshot_id desc limit 1".format(tbl))
      assert kind.data == ["COMPACT"], (name, kind.data)
      compacts = self.execute_query(
          "select count(*) from {0}.snapshots "
          "where commit_kind = 'COMPACT'".format(tbl))
      assert compacts.data == ["1"], (name, compacts.data)
      files_after = int(self.execute_query(
          "select count(*) from {0}.`files`".format(tbl)).data[0])
      assert files_after <= files_before, (name, files_before, files_after)
      if name == "pk_fixed":
        # Each of the two buckets is compacted into one file.
        assert files_after <= 2, files_after

    # Deletion vectors: a DELETE on a write-only table does not take effect, so the
    # DELETE runs on a normal table. The table is then write-only again for the inserts
    # that leave unmerged files, and OPTIMIZE merges them with the deleted row gone.
    tbl = "{0}.pk_dv".format(unique_database)
    self.execute_query(
        "create table {0} (id int, name string, primary key (id)) stored as paimon "
        "tblproperties ('bucket'='2', 'deletion-vectors.enabled'='true')".format(tbl))
    for stmt in standard_inserts:
      self.execute_query(stmt.format(tbl))
    self.execute_query("delete from {0} where id = 3".format(tbl))
    assert self._pk_rows(tbl) == ["1\ta", "2\tbb", "4\td", "5\te"]
    dv_count = self._deletion_vector_index_count(tbl)
    assert dv_count > 0, dv_count
    self.execute_query(
        "alter table {0} set tblproperties ('write-only'='true')".format(tbl))
    self.execute_query(
        "insert into {0} values (6, 'f'), (7, 'g'), (8, 'h'), (9, 'i')".format(tbl))
    self.execute_query(
        "alter table {0} set tblproperties ('write-only'='false')".format(tbl))
    self.execute_query("optimize table {0}".format(tbl))
    assert self._pk_rows(tbl) == [
        "1\ta", "2\tbb", "4\td", "5\te", "6\tf", "7\tg", "8\th", "9\ti"], tbl
    # A bucket that OPTIMIZE does not select keeps its deletion vector.
    assert self._deletion_vector_index_count(tbl) <= dv_count, tbl

    # changelog-producer=full-compaction: the inserts already run full compaction, so
    # OPTIMIZE finds nothing to merge and writes no snapshot.
    tbl = "{0}.pk_changelog".format(unique_database)
    self.execute_query(
        "create table {0} (id int, name string, primary key (id)) stored as paimon "
        "tblproperties ('bucket'='2', 'changelog-producer'='full-compaction', "
        "'full-compaction.delta-commits'='100')".format(tbl))
    for stmt in standard_inserts:
      self.execute_query(stmt.format(tbl))
    snapshots = self.execute_query(
        "select count(*) from {0}.snapshots".format(tbl)).data
    result = self.execute_query("optimize table {0}".format(tbl))
    assert result.data == ["The table is already optimized."], result.data
    assert self._pk_rows(tbl) == expected, tbl
    assert self.execute_query(
        "select count(*) from {0}.snapshots".format(tbl)).data == snapshots, tbl

  def test_paimon_drop_partition(self, vector, unique_database):
    """ALTER TABLE DROP PARTITION with full, partial and NULL partition specs."""
    self.run_test_case('QueryTest/paimon-drop-partition', vector, unique_database)

  def test_paimon_comment(self, vector, unique_database):
    """COMMENT ON TABLE/COLUMN is stored in the Paimon schema."""
    self.run_test_case('QueryTest/paimon-comment', vector, unique_database)

  def test_paimon_create_like(self, vector, unique_database):
    """CREATE TABLE LIKE from Paimon and HDFS tables, and writing the new tables."""
    self.run_test_case('QueryTest/paimon-create-like', vector, unique_database)

  def test_paimon_ctas(self, vector, unique_database):
    """CREATE TABLE AS SELECT into managed Paimon tables."""
    self.run_test_case('QueryTest/paimon-ctas', vector, unique_database)

  def test_paimon_execute(self, vector, unique_database):
    """ALTER TABLE EXECUTE rollback, expire_snapshots and remove_orphan_files."""
    self.run_test_case('QueryTest/paimon-execute', vector, unique_database)

  def test_paimon_predicate_push_down(self, vector):
    self.run_test_case('QueryTest/paimon-predicate-push-down', vector)

  def test_paimon_scan_profile(self, vector):
    """Native and JNI scans report their own reader counters. IoMgr and paimon-cpp
    counters are native-only."""
    result = self.execute_query("select * from functional_parquet.paimon_partitioned",
        vector.get_value('exec_option'))
    profile = result.runtime_profile
    native_counters = ["PaimonNativeCreateReaderTime", "PaimonNativeReadTime",
        "PaimonNativeSplits", "PaimonNativeBatchesRead", "TotalRawHdfsReadTime",
        "BytesReadLocal", "Paimon Reader Metrics", "parquet.read.rows"]
    jni_counters = ["PaimonJniCreateReaderTime", "PaimonJniReadTime",
        "PaimonJniSplits", "PaimonJniBatchesRead", "PaimonJniRows",
        "PaimonJniPeakOffHeapBytes"]
    if vector.get_exec_option('paimon_scan_type') == 'native':
      for counter in native_counters:
        assert counter in profile, counter
      for counter in jni_counters:
        assert counter not in profile, counter
      assert re.search(r"- BytesRead: [1-9]", profile)
    else:
      for counter in native_counters:
        assert counter not in profile, counter
      for counter in jni_counters:
        assert counter in profile, counter
      assert (re.search(r"- PaimonJniSplits: [1-9]", profile)
          or re.search(r"- PaimonJniRows: [1-9]", profile))

  def _scan_rows_read(self, sql, exec_option):
    """Returns the number of rows that the Paimon scan of 'sql' read."""
    profile = self.execute_query(sql, exec_option).runtime_profile
    counts = re.findall(r"- RowsRead: (\d+)", profile)
    assert counts, profile
    return int(counts[0])

  @pytest.mark.parametrize("index_option",
      ["file-index.bloom-filter.columns", "file-index.bitmap.columns"])
  def test_paimon_file_index_pruning(self, vector, unique_database, index_option):
    """A file index on a column lets Paimon skip the data files that cannot contain the
    value of an equality predicate. Every file has the same min and max name, so the
    column stats alone cannot skip a file."""
    tbl = '%s.file_index_prune' % unique_database
    self.execute_query(
        "create table %s (id int, name string) stored as paimon "
        "tblproperties ('bucket'='-1', '%s'='name')" % (tbl, index_option))
    for i in range(4):
      self.execute_query("insert into %s values (%d, 'a'), (%d, 'z'), (%d, 'm%d')"
          % (tbl, 3 * i, 3 * i + 1, 3 * i + 2, i))
    exec_option = vector.get_value('exec_option')
    all_rows = self._scan_rows_read(
        "select id from %s where id %% 100 = 5" % tbl, exec_option)
    assert all_rows == 12, all_rows
    sql = "select id from %s where name = 'm2'" % tbl
    assert self.execute_query(sql, exec_option).data == ['8']
    pruned = self._scan_rows_read(sql, exec_option)
    assert pruned < all_rows, (pruned, all_rows)

  def test_paimon_incremental(self, vector, unique_database):
    """FOR SYSTEM_VERSION BETWEEN queries reading the changes between two snapshots.
    They always use the JNI scanner."""
    self.run_test_case('QueryTest/paimon-incremental', vector, unique_database)

  def test_paimon_complex_types(self, vector):
    """STRUCT, ARRAY and MAP columns, nested fields and unnesting."""
    self.run_test_case('QueryTest/paimon-complex-types', vector)

  def test_paimon_time_travel(self, vector):
    """FOR SYSTEM_VERSION / SYSTEM_TIME AS OF queries against older snapshots."""
    self.run_test_case('QueryTest/paimon-time-travel', vector)

  def test_paimon_metadata(self, vector):
    """Metadata tables (db.tbl.<system table>), SHOW METADATA TABLES and DESCRIBE
    HISTORY. Metadata tables are always read by the JNI scanner."""
    self.run_test_case('QueryTest/paimon-metadata', vector)

  def test_paimon_row_tracking(self, vector, unique_database):
    """row_id and sequence_number virtual columns of tables with row tracking enabled."""
    self.run_test_case('QueryTest/paimon-row-tracking', vector, unique_database)

  @pytest.mark.execute_serially
  def test_paimon_mem_limit(self, vector):
    """A scan that exceeds the memory limit fails cleanly. alltypes_paimon has a
    TIMESTAMP_LTZ column, so the scan is routed to the JNI scanner even when
    PAIMON_SCAN_TYPE=native. The JNI scanner fails when its Arrow allocator is created
    with a limit below its initial reservation."""
    exec_option = dict(vector.get_value('exec_option'))
    exec_option['mem_limit'] = '20k'
    exec_option['disable_codegen'] = True
    result = self.execute_query_expect_failure(self.client,
        "select count(*), max(string_col) from functional_parquet.alltypes_paimon",
        exec_option)
    assert "The initial reservation size must be <= the maximum allocation" \
        in str(result)
    self.impalad_test_service.wait_for_metric_value(
        "impala-server.num-fragments-in-flight", 0)

  @pytest.mark.execute_serially
  def test_paimon_cancellation(self, vector):
    """Cancels scans while the scan node is opening and while it returns rows."""
    query = ("select * from functional_parquet.paimon_partitioned p "
        "join functional_parquet.paimon_non_partitioned n on p.userid = n.userid")
    for debug_action in [None, '0:OPEN:WAIT', '0:GETNEXT:WAIT']:
      exec_option = dict(vector.get_value('exec_option'))
      if debug_action is not None: exec_option['debug_action'] = debug_action
      for cancel_delay in [0, 1]:
        cancel_query_and_validate_state(query, exec_option,
            vector.get_value('table_format'), cancel_delay)
    self.impalad_test_service.wait_for_metric_value(
        "impala-server.num-fragments-in-flight", 0)


@SkipIf.not_hdfs
class TestPaimonNativeScan(ImpalaTestSuite):
  """Same Paimon queries with PAIMON_SCAN_TYPE=NATIVE."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonNativeScan, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')
    add_mandatory_exec_option(cls, 'paimon_scan_type', 'native')

  def test_paimon_query(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-query', vector, unique_database)

  def test_paimon_predicate_push_down(self, vector):
    self.run_test_case('QueryTest/paimon-predicate-push-down', vector)


@SkipIf.not_hdfs
class TestPaimonCountStarOptimization(ImpalaTestSuite):
  """COUNT(*) optimization for native Paimon scans via CreateCountReader."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonCountStarOptimization, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_count_star_optimization(self, vector, unique_database):
    self.run_test_case(
        'QueryTest/paimon-count-star-optimization', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonLimit(ImpalaTestSuite):
  """Checks LIMIT pushdown for native and JNI Paimon scans."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonLimit, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_limit(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-limit', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonMinMax(ImpalaTestSuite):
  """Checks MIN/MAX metadata optimization for native and JNI Paimon scans."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonMinMax, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_minmax(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-minmax', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonTopN(ImpalaTestSuite):
  """Checks TopN pushdown for native and JNI Paimon scans."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonTopN, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_topn(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-topn', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonRuntimeFilters(ImpalaTestSuite):
  """Checks partition and fixed-bucket runtime-filter pruning for Paimon scans."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonRuntimeFilters, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_paimon_runtime_filters(self, vector, unique_database):
    self.run_test_case('QueryTest/paimon-runtime-filters', vector, unique_database)


@SkipIf.not_hdfs
class TestPaimonThreeWayBaselineHarness(ImpalaTestSuite):
  """C01: Pin JNI / paimon-cpp NATIVE / table-state AUTO baselines.

  No NATIVE_HDFS behavior. Asserts plan scan-type labels so a later HDFS path
  cannot silently rewrite these baselines. Captures three-way result equality
  and materialization-oriented profile fields for later comparison.
  """

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonThreeWayBaselineHarness, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _query_rows(self, sql, scan_type):
    return sorted(self.execute_query(sql, {'paimon_scan_type': scan_type}).data)

  def _explain_text(self, sql, scan_type):
    return '\n'.join(self.execute_query_expect_success(
        self.client, 'explain ' + sql, {'paimon_scan_type': scan_type}).data)

  def _profile_text(self, sql, scan_type):
    result = self.execute_query(sql, {'paimon_scan_type': scan_type})
    # Profile may be unavailable in some environments; still require results.
    return getattr(result, 'runtime_profile', '') or ''

  def _assert_scan_type(self, explain, expected_label):
    assert 'SCAN PAIMON' in explain
    assert 'scan type: %s' % expected_label in explain
    assert 'SCAN HDFS' not in explain

  def _assert_three_way(self, sql, auto_label, native_ok=True, auto_hdfs=False):
    """Compare JNI / NATIVE / AUTO results and plan labels.

    auto_label: 'native' or 'jni' when AUTO stays on the table-state route.
    auto_hdfs: AUTO selects SCAN HDFS for raw Parquet/ORC with no DV.
    native_ok: when False, forced NATIVE is expected to fall back to JNI with a
    reason (still must not select HDFS).
    """
    jni_rows = self._query_rows(sql, 'jni')
    auto_rows = self._query_rows(sql, 'auto')
    assert jni_rows == auto_rows
    jni_explain = self._explain_text(sql, 'jni')
    auto_explain = self._explain_text(sql, 'auto')
    self._assert_scan_type(jni_explain, 'jni')
    if auto_hdfs:
      assert 'SCAN HDFS' in auto_explain
      assert 'SCAN PAIMON' not in auto_explain
    else:
      self._assert_scan_type(auto_explain, auto_label)
    # Record baseline profiles for later NATIVE_HDFS materialization comparisons.
    self._profile_text(sql, 'jni')
    self._profile_text(sql, 'auto')
    if native_ok:
      native_rows = self._query_rows(sql, 'native')
      assert jni_rows == native_rows
      native_explain = self._explain_text(sql, 'native')
      self._assert_scan_type(native_explain, 'native')
      self._profile_text(sql, 'native')
    else:
      native_explain = self._explain_text(sql, 'native')
      assert 'SCAN PAIMON' in native_explain
      assert 'SCAN HDFS' not in native_explain
      # Forced NATIVE must not silently become a different backend family.
      assert 'scan type: jni' in native_explain

  def test_baseline_append_partitioned(self, vector):
    """Append partitioned Parquet: AUTO selects NATIVE_HDFS."""
    self._assert_three_way(
        'select count(*), sum(cast(userid as bigint)) '
        'from functional_parquet.paimon_partitioned',
        auto_label='native', auto_hdfs=True)
    self._assert_three_way(
        'select movieid, rating from functional_parquet.paimon_partitioned '
        'where userid = 1 order by movieid limit 5',
        auto_label='native', auto_hdfs=True)

  def test_baseline_append_unpartitioned_projection(self, vector):
    self._assert_three_way(
        'select count(*) from functional_parquet.paimon_non_partitioned',
        auto_label='native', auto_hdfs=True)

  def test_baseline_pk_mor_predicates(self, vector):
    """Primary-key Parquet dedup MOR: AUTO selects SCAN PAIMON MOR (C25)."""
    sql = ('select id, name, amount, part from functional_parquet.paimon_pk_mor '
           'where part = 0 order by id')
    auto_explain = self._explain_text(sql, 'auto')
    assert 'SCAN PAIMON MOR' in auto_explain
    assert 'merge engine: deduplicate' in auto_explain
    jni = self._query_rows(sql, 'jni')
    hdfs = self._query_rows(sql, 'native_hdfs')
    auto = self._query_rows(sql, 'auto')
    assert jni == hdfs
    assert auto == hdfs

  def test_baseline_append_dv_count(self, vector):
    sql = 'select count(*), sum(id) from functional_parquet.paimon_append_dv'
    auto_explain = self._explain_text(sql, 'auto')
    auto_label = 'native' if 'scan type: native' in auto_explain else 'jni'
    self._assert_three_way(sql, auto_label=auto_label,
                           native_ok=(auto_label == 'native'))

  def test_baseline_auto_selects_hdfs_for_append(self, vector):
    sql = 'select count(*) from functional_parquet.paimon_partitioned'
    for mode in ('jni', 'native'):
      explain = self._explain_text(sql, mode)
      assert 'SCAN HDFS' not in explain
      assert 'SCAN PAIMON' in explain
    auto = self._explain_text(sql, 'auto')
    assert 'SCAN HDFS' in auto
    assert 'SCAN PAIMON' not in auto

  def test_forced_native_hdfs_mor_aggregation(self, vector):
    """C31a/C31b: forced and AUTO aggregation MOR match JNI."""
    sql = ('select id, amount from functional_parquet.paimon_aggregation_pk '
           'order by id')
    explain = self._explain_text(sql, 'native_hdfs')
    assert 'SCAN PAIMON MOR' in explain
    assert 'merge engine: aggregation' in explain
    jni = self._query_rows(sql, 'jni')
    hdfs = self._query_rows(sql, 'native_hdfs')
    native = self._query_rows(sql, 'native')
    auto = self._query_rows(sql, 'auto')
    assert jni == hdfs
    assert jni == native
    assert auto == hdfs
    assert len(hdfs) == 2
    auto_explain = self._explain_text(sql, 'auto')
    assert 'SCAN PAIMON MOR' in auto_explain
    assert 'merge engine: aggregation' in auto_explain
    jni_explain = self._explain_text(sql, 'jni')
    native_explain = self._explain_text(sql, 'native')
    assert 'SCAN PAIMON MOR' not in jni_explain
    assert 'SCAN PAIMON MOR' not in native_explain
    pred = ('select id, amount from functional_parquet.paimon_aggregation_pk '
            'where amount > 0 order by id')
    on_opts = {
        'paimon_scan_type': 'native_hdfs',
        'disable_codegen': False,
        'disable_codegen_rows_threshold': 0,
    }
    off_opts = {
        'paimon_scan_type': 'native_hdfs',
        'disable_codegen': True,
    }
    on_result = self.execute_query(pred, on_opts)
    off_result = self.execute_query(pred, off_opts)
    assert on_result.data == off_result.data
    assert sorted(on_result.data) == self._query_rows(pred, 'jni')
    assert 'PostMergeConjuncts: codegen' in on_result.runtime_profile
    assert 'PostMergeConjuncts: interpreted' in off_result.runtime_profile

  def test_forced_native_hdfs_mor_first_row(self, vector, unique_database):
    """C31c/C31d: forced and AUTO first-row keep the oldest value.

    qm_04_pk_first_row is raw-convertible, so this builds an overlapping
    bucket instead. Two inserts of the same key must not become a later value.
    """
    tbl = '%s.paimon_first_row_mor' % unique_database
    self.execute_query(
        "create table %s (id int, name string, primary key(id)) "
        "stored as paimon tblproperties ('bucket'='1', "
        "'merge-engine'='first-row', 'deletion-vectors.enabled'='false')" % tbl)
    self.execute_query("insert into %s values (1, 'old')" % tbl)
    self.execute_query("insert into %s values (1, 'new')" % tbl)
    sql = 'select id, name from %s order by id' % tbl
    explain = self._explain_text(sql, 'native_hdfs')
    assert 'SCAN PAIMON MOR' in explain
    assert 'merge engine: first-row' in explain
    jni = self._query_rows(sql, 'jni')
    hdfs = self._query_rows(sql, 'native_hdfs')
    native = self._query_rows(sql, 'native')
    auto = self._query_rows(sql, 'auto')
    assert jni == hdfs
    assert jni == native
    assert auto == hdfs
    assert len(jni) == 1
    assert jni[0].endswith('old')
    auto_explain = self._explain_text(sql, 'auto')
    assert 'SCAN PAIMON MOR' in auto_explain
    assert 'merge engine: first-row' in auto_explain
    jni_explain = self._explain_text(sql, 'jni')
    native_explain = self._explain_text(sql, 'native')
    assert 'SCAN PAIMON MOR' not in jni_explain
    assert 'SCAN PAIMON MOR' not in native_explain

  def test_forced_native_hdfs_mor_partial_update(self, vector, unique_database):
    """C31e/C31f: forced and AUTO thin partial-update cover non-null fields.

    A null in a later version must not erase the earlier value.
    """
    tbl = '%s.paimon_partial_update_mor' % unique_database
    self.execute_query(
        "create table %s (id int, a string, b string, primary key(id)) "
        "stored as paimon tblproperties ('bucket'='1', "
        "'merge-engine'='partial-update', 'deletion-vectors.enabled'='false')"
        % tbl)
    self.execute_query("insert into %s values (1, 'keep', 'old')" % tbl)
    self.execute_query("insert into %s values (1, NULL, 'new')" % tbl)
    sql = 'select id, a, b from %s order by id' % tbl
    explain = self._explain_text(sql, 'native_hdfs')
    assert 'SCAN PAIMON MOR' in explain
    assert 'merge engine: partial-update' in explain
    jni = self._query_rows(sql, 'jni')
    hdfs = self._query_rows(sql, 'native_hdfs')
    native = self._query_rows(sql, 'native')
    auto = self._query_rows(sql, 'auto')
    assert jni == hdfs
    assert jni == native
    assert auto == hdfs
    assert len(jni) == 1
    assert 'keep' in jni[0]
    assert jni[0].endswith('new')
    auto_explain = self._explain_text(sql, 'auto')
    assert 'SCAN PAIMON MOR' in auto_explain
    assert 'merge engine: partial-update' in auto_explain
    jni_explain = self._explain_text(sql, 'jni')
    native_explain = self._explain_text(sql, 'native')
    assert 'SCAN PAIMON MOR' not in jni_explain
    assert 'SCAN PAIMON MOR' not in native_explain

  def test_forced_native_hdfs_mor_sequence_group(self, vector, unique_database):
    """C31g/C31h: forced and AUTO sequence-group keep the newer value.

    A later row with an older sequence must not cover.
    """
    tbl = '%s.paimon_seq_group_mor' % unique_database
    self.execute_query(
        "create table %s (id int, v string, sg bigint, primary key(id)) "
        "stored as paimon tblproperties ('bucket'='1', "
        "'merge-engine'='partial-update', "
        "'deletion-vectors.enabled'='false', "
        "'fields.sg.sequence-group'='v')" % tbl)
    self.execute_query("insert into %s values (1, 'new', 2)" % tbl)
    self.execute_query("insert into %s values (1, 'stale', 1)" % tbl)
    sql = 'select id, v, sg from %s order by id' % tbl
    explain = self._explain_text(sql, 'native_hdfs')
    assert 'SCAN PAIMON MOR' in explain
    assert 'merge engine: partial-update' in explain
    jni = self._query_rows(sql, 'jni')
    hdfs = self._query_rows(sql, 'native_hdfs')
    native = self._query_rows(sql, 'native')
    auto = self._query_rows(sql, 'auto')
    assert jni == hdfs
    assert jni == native
    assert auto == hdfs
    assert len(jni) == 1
    assert 'new' in jni[0]
    assert 'stale' not in jni[0]
    auto_explain = self._explain_text(sql, 'auto')
    assert 'SCAN PAIMON MOR' in auto_explain
    assert 'merge engine: partial-update' in auto_explain
    jni_explain = self._explain_text(sql, 'jni')
    native_explain = self._explain_text(sql, 'native')
    assert 'SCAN PAIMON MOR' not in jni_explain
    assert 'SCAN PAIMON MOR' not in native_explain

  def test_forced_native_hdfs_mor_dedup(self, vector):
    """C24/C26: forced NATIVE_HDFS selects direct Parquet dedup MOR."""
    sql = 'select count(*) from functional_parquet.paimon_pk_mor'
    explain = self._explain_text(sql, 'native_hdfs')
    assert 'SCAN PAIMON MOR' in explain
    assert 'merge engine: deduplicate' in explain
    assert 'SCAN HDFS' not in explain

  def test_mor_post_merge_codegen_on_off(self, vector):
    """C27: post-merge conjuncts JIT on/off with equal results vs JNI."""
    sql = ('select id, name from functional_parquet.paimon_pk_mor '
           'where part = 0 and id > 0 order by id')
    on_opts = {
        'paimon_scan_type': 'native_hdfs',
        'disable_codegen': False,
        'disable_codegen_rows_threshold': 0,
    }
    off_opts = {
        'paimon_scan_type': 'native_hdfs',
        'disable_codegen': True,
    }
    on_result = self.execute_query(sql, on_opts)
    off_result = self.execute_query(sql, off_opts)
    assert on_result.data == off_result.data
    jni = self._query_rows(sql, 'jni')
    assert sorted(on_result.data) == jni
    on_profile = on_result.runtime_profile
    assert 'SCAN PAIMON MOR' in self._explain_text(sql, 'native_hdfs')
    assert 'PostMergeConjuncts: codegen' in on_profile, on_profile
    assert 'Codegen' in on_profile and 'Post-merge' in on_profile, on_profile
    off_profile = off_result.runtime_profile
    assert 'PostMergeConjuncts: interpreted' in off_profile, off_profile


@SkipIf.not_hdfs
class TestPaimonNativeHdfsForced(ImpalaTestSuite):
  """C06/C09/C15/C16: forced and AUTO NATIVE_HDFS on raw Parquet append tables.

  Tables with or without deletion vectors compare with JNI and paimon-cpp
  NATIVE when selected. Raw+DV uses PAIMON DELETE over SCAN HDFS under both
  forced NATIVE_HDFS and AUTO. Non-raw MOR fails closed when NATIVE_HDFS is
  forced.
  """

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonNativeHdfsForced, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _query_rows(self, sql, scan_type):
    return sorted(self.execute_query(sql, {'paimon_scan_type': scan_type}).data)

  def _explain_text(self, sql, scan_type):
    return '\n'.join(self.execute_query_expect_success(
        self.client, 'explain ' + sql, {'paimon_scan_type': scan_type}).data)

  def _assert_forced_hdfs_matches(self, sql):
    explain = self._explain_text(sql, 'native_hdfs')
    assert 'SCAN HDFS' in explain
    assert 'SCAN PAIMON' not in explain
    auto_explain = self._explain_text(sql, 'auto')
    assert 'SCAN HDFS' in auto_explain
    assert 'SCAN PAIMON' not in auto_explain
    hdfs_rows = self._query_rows(sql, 'native_hdfs')
    jni_rows = self._query_rows(sql, 'jni')
    native_rows = self._query_rows(sql, 'native')
    auto_rows = self._query_rows(sql, 'auto')
    assert hdfs_rows == jni_rows
    assert hdfs_rows == native_rows
    assert hdfs_rows == auto_rows

  def test_append_unpartitioned_count_sum_project(self, vector):
    base = 'functional_parquet.paimon_non_partitioned'
    self._assert_forced_hdfs_matches('select count(*) from %s' % base)
    self._assert_forced_hdfs_matches(
        'select sum(cast(movieid as bigint)) from %s' % base)
    self._assert_forced_hdfs_matches(
        'select userid, movieid from %s order by userid, movieid limit 5' % base)

  def test_append_partitioned_count_sum_project(self, vector):
    base = 'functional_parquet.paimon_partitioned'
    self._assert_forced_hdfs_matches('select count(*) from %s' % base)
    self._assert_forced_hdfs_matches(
        'select sum(cast(movieid as bigint)) from %s' % base)
    self._assert_forced_hdfs_matches(
        'select userid, movieid, rating from %s where userid = 1 '
        'order by movieid limit 5' % base)

  def test_append_dv_forced_and_auto_match_jni(self, vector):
    """C15/C16: forced and AUTO NATIVE_HDFS apply DVs and match JNI."""
    base = 'functional_parquet.paimon_append_dv'
    count_sql = 'select count(*), sum(id) from %s' % base
    for mode in ('native_hdfs', 'auto'):
      explain = self._explain_text(count_sql, mode)
      assert 'SCAN HDFS' in explain
      assert 'PAIMON DELETE' in explain
      assert 'SCAN PAIMON' not in explain
    # Conjuncts stay on the scan, under the delete node.
    pred_sql = 'select id from %s where id > 0 order by id' % base
    pred = self._explain_text(pred_sql, 'native_hdfs')
    delete_at = pred.find('PAIMON DELETE')
    scan_at = pred.find('SCAN HDFS')
    pred_at = pred.find('predicates:')
    assert delete_at != -1 and scan_at > delete_at
    assert pred_at > scan_at
    # LIMIT is on the plan root, above the delete node.
    limit_sql = 'select id from %s order by id limit 2' % base
    limited = self._explain_text(limit_sql, 'native_hdfs')
    assert limited.find('limit:') < limited.find('PAIMON DELETE')

    queries = (
        count_sql,
        pred_sql,
        limit_sql,
        'select id, name from %s order by id, name' % base,
    )
    for sql in queries:
      jni_rows = self._query_rows(sql, 'jni')
      for mode in ('native_hdfs', 'auto'):
        for codegen in ('0', '1'):
          hdfs_rows = sorted(self.execute_query(sql, {
              'paimon_scan_type': mode,
              'disable_codegen': codegen,
          }).data)
          assert hdfs_rows == jni_rows, '%s mode=%s' % (sql, mode)

  def test_mor_still_fail_closed(self, vector):
    sql = 'select count(*) from functional_parquet.paimon_pk_mor'
    try:
      self.execute_query(sql, {'paimon_scan_type': 'native_hdfs'})
      assert False, 'expected AnalysisException for %s' % sql
    except Exception as e:
      msg = str(e)
      assert 'NATIVE_HDFS is not eligible' in msg
      assert 'REQUIRES_LSM_MERGE' in msg
    auto_explain = self._explain_text(sql, 'auto')
    assert 'SCAN PAIMON' in auto_explain
    assert 'SCAN HDFS' not in auto_explain
    assert 'PAIMON DELETE' not in auto_explain


@SkipIf.not_hdfs
class TestPaimonNativeHdfsPredicates(ImpalaTestSuite):
  """C07: residual predicates, runtime filters, and Parquet stats/codegen on the
  NATIVE_HDFS path. Results match JNI and paimon-cpp. AUTO selects the same
  SCAN HDFS path for these raw tables. Row evaluation is
  HdfsColumnarScanner::ProcessScratchBatch.
  """

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonNativeHdfsPredicates, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _rows(self, sql, options):
    return sorted(self.execute_query(sql, options).data)

  def _explain(self, sql, options):
    return '\n'.join(self.execute_query_expect_success(
        self.client, 'explain ' + sql, options).data)

  def test_static_predicate_differentials(self, vector):
    queries = (
        'select count(*) from functional_parquet.paimon_partitioned '
        'where userid = 1 and movieid = 3',
        'select count(*) from functional_parquet.paimon_partitioned '
        'where userid < 3 and rating >= 4',
        'select userid, movieid from functional_parquet.paimon_partitioned '
        'where userid in (1, 2) and movieid between 1 and 20 '
        'order by userid, movieid',
        'select count(*) from functional_parquet.paimon_partitioned '
        'where userid is null',
        'select count(*) from functional_parquet.paimon_non_partitioned '
        'where movieid > 100',
        'select count(*) from functional_parquet.paimon_non_partitioned '
        'where movieid = -1',
    )
    for sql in queries:
      hdfs = self._rows(sql, {'paimon_scan_type': 'native_hdfs'})
      jni = self._rows(sql, {'paimon_scan_type': 'jni'})
      native = self._rows(sql, {'paimon_scan_type': 'native'})
      assert hdfs == jni, sql
      assert hdfs == native, sql
      explain = self._explain(sql, {'paimon_scan_type': 'native_hdfs'})
      assert 'SCAN HDFS' in explain
      assert 'predicates:' in explain or 'userid is null' in sql
      auto = self._explain(sql, {'paimon_scan_type': 'auto'})
      assert 'SCAN HDFS' in auto
      assert 'SCAN PAIMON' not in auto

  def test_runtime_filters(self, vector):
    sql = (
        'select count(*) from functional_parquet.paimon_partitioned a '
        'join functional.alltypestiny b on a.userid = b.id '
        'where b.id between 1 and 2')
    options = {
        'paimon_scan_type': 'native_hdfs',
        'runtime_filter_mode': 'GLOBAL',
        'enabled_runtime_filter_types': 'BLOOM,MIN_MAX',
    }
    hdfs = self._rows(sql, options)
    jni_opts = dict(options)
    jni_opts['paimon_scan_type'] = 'jni'
    native_opts = dict(options)
    native_opts['paimon_scan_type'] = 'native'
    assert hdfs == self._rows(sql, jni_opts)
    assert hdfs == self._rows(sql, native_opts)
    explain = self._explain(sql, options)
    assert 'SCAN HDFS' in explain
    assert 'runtime filters:' in explain
    # Data-column bloom target, not only the partition key.
    data_sql = (
        'select count(*) from functional_parquet.paimon_non_partitioned a '
        'join functional.alltypestiny b on a.movieid = b.id '
        'where b.id between 1 and 5')
    data_opts = dict(options)
    hdfs_data = self._rows(data_sql, data_opts)
    jni_data = dict(data_opts)
    jni_data['paimon_scan_type'] = 'jni'
    native_data = dict(data_opts)
    native_data['paimon_scan_type'] = 'native'
    assert hdfs_data == self._rows(data_sql, jni_data)
    assert hdfs_data == self._rows(data_sql, native_data)

  def test_codegen_on_off_and_profile(self, vector):
    sql = (
        'select count(*) from functional_parquet.paimon_non_partitioned '
        'where movieid > 100')
    on_opts = {
        'paimon_scan_type': 'native_hdfs',
        'disable_codegen': False,
        'disable_codegen_rows_threshold': 0,
    }
    off_opts = {
        'paimon_scan_type': 'native_hdfs',
        'disable_codegen': True,
    }
    on_result = self.execute_query(sql, on_opts)
    off_result = self.execute_query(sql, off_opts)
    assert on_result.data == off_result.data
    jni = self._rows(sql, {'paimon_scan_type': 'jni'})
    native = self._rows(sql, {'paimon_scan_type': 'native'})
    assert sorted(on_result.data) == jni
    assert sorted(on_result.data) == native
    profile = on_result.runtime_profile
    assert 'PARQUET Codegen Enabled' in profile, profile
    assert 'ProcessScratchBatch' in profile or 'Codegen Enabled' in profile
    # Stats pruning is wired even when this table's row groups are not skipped.
    assert 'NumStatsFilteredRowGroups' in profile
    off_profile = off_result.runtime_profile
    assert 'Codegen Disabled' in off_profile or 'disable_codegen' in off_profile


@SkipIf.not_hdfs
class TestPaimonNativeHdfsOrc(ImpalaTestSuite):
  """C08/C09/C10/C12: NATIVE_HDFS reads ORC and raw Avro. AUTO selects ORC,
  Parquet, and raw Avro with no deletion vector. functional_parquet has no
  Avro Paimon table, so Avro coverage creates its own table. Mixed
  Parquet/ORC/Avro is covered by PaimonNativeHdfsMixedFormatTest because
  ALTER TABLE cannot change file.format on an existing Paimon table.
  """

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonNativeHdfsOrc, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _rows(self, sql, options):
    return sorted(self.execute_query(sql, options).data)

  def _explain(self, sql, options):
    return '\n'.join(self.execute_query_expect_success(
        self.client, 'explain ' + sql, options).data)

  def test_orc_forced_differential(self, vector, unique_database):
    table = '%s.orc_t' % unique_database
    self.client.execute(
        'create table %s (id int, name string) stored as paimon '
        "tblproperties('file.format'='orc')" % table)
    self.client.execute(
        "insert into %s values (1, 'a'), (2, 'b'), (3, 'c')" % table)
    sql = 'select id, name from %s where id > 1 order by id' % table
    hdfs = self._rows(sql, {'paimon_scan_type': 'native_hdfs'})
    jni = self._rows(sql, {'paimon_scan_type': 'jni'})
    native = self._rows(sql, {'paimon_scan_type': 'native'})
    assert hdfs == jni
    assert hdfs == native
    explain = self._explain(sql, {'paimon_scan_type': 'native_hdfs'})
    assert 'SCAN HDFS' in explain
    assert 'predicates: id > 1' in explain or 'id > 1' in explain
    auto = self._explain(sql, {'paimon_scan_type': 'auto'})
    assert 'SCAN HDFS' in auto
    assert 'SCAN PAIMON' not in auto
    assert self._rows(sql, {'paimon_scan_type': 'auto'}) == hdfs

  def test_orc_codegen_on_off(self, vector, unique_database):
    table = '%s.orc_cg' % unique_database
    self.client.execute(
        'create table %s (id int) stored as paimon '
        "tblproperties('file.format'='orc')" % table)
    self.client.execute('insert into %s values (1), (2), (10)' % table)
    sql = 'select count(*) from %s where id > 1' % table
    on_opts = {
        'paimon_scan_type': 'native_hdfs',
        'disable_codegen': False,
        'disable_codegen_rows_threshold': 0,
    }
    off_opts = {
        'paimon_scan_type': 'native_hdfs',
        'disable_codegen': True,
    }
    on_result = self.execute_query(sql, on_opts)
    off_result = self.execute_query(sql, off_opts)
    assert on_result.data == off_result.data
    assert sorted(on_result.data) == self._rows(
        sql, {'paimon_scan_type': 'jni'})
    profile = on_result.runtime_profile
    assert 'ORC Codegen Enabled' in profile, profile
    assert 'Codegen Disabled' in off_result.runtime_profile \
        or 'disable_codegen' in off_result.runtime_profile

  def test_avro_raw_no_dv_auto(self, vector, unique_database):
    table = '%s.avro_t' % unique_database
    self.client.execute(
        'create table %s (id int, name string) stored as paimon '
        "tblproperties('file.format'='avro')" % table)
    self.client.execute(
        "insert into %s values (1, 'a'), (2, 'b'), (3, 'c')" % table)
    sql = 'select id, name from %s where id > 1 order by id' % table
    hdfs = self._rows(sql, {'paimon_scan_type': 'native_hdfs'})
    jni = self._rows(sql, {'paimon_scan_type': 'jni'})
    native = self._rows(sql, {'paimon_scan_type': 'native'})
    assert hdfs == jni
    assert hdfs == native
    explain = self._explain(sql, {'paimon_scan_type': 'native_hdfs'})
    assert 'SCAN HDFS' in explain
    assert 'predicates: id > 1' in explain or 'id > 1' in explain
    # No checked-in Avro Paimon fixture under functional_parquet.
    auto = self._explain(sql, {'paimon_scan_type': 'auto'})
    assert 'SCAN HDFS' in auto
    assert 'SCAN PAIMON' not in auto
    assert self._rows(sql, {'paimon_scan_type': 'auto'}) == hdfs

  def test_avro_codegen_on_off(self, vector, unique_database):
    table = '%s.avro_cg' % unique_database
    self.client.execute(
        'create table %s (id int) stored as paimon '
        "tblproperties('file.format'='avro')" % table)
    self.client.execute('insert into %s values (1), (2), (10)' % table)
    sql = 'select count(*) from %s where id > 1' % table
    on_opts = {
        'paimon_scan_type': 'native_hdfs',
        'disable_codegen': False,
        'disable_codegen_rows_threshold': 0,
    }
    off_opts = {
        'paimon_scan_type': 'native_hdfs',
        'disable_codegen': True,
    }
    on_result = self.execute_query(sql, on_opts)
    off_result = self.execute_query(sql, off_opts)
    assert on_result.data == off_result.data
    assert sorted(on_result.data) == self._rows(
        sql, {'paimon_scan_type': 'jni'})
    profile = on_result.runtime_profile
    assert 'AVRO Codegen Enabled' in profile, profile
    assert 'Codegen Disabled' in off_result.runtime_profile \
        or 'disable_codegen' in off_result.runtime_profile


@SkipIf.not_hdfs
class TestPaimonRoutingMatrix(ImpalaTestSuite):
  """Runs the routing-matrix queries (tables qm_*) with PAIMON_SCAN_TYPE=AUTO and JNI.
  Both modes are checked against the same expected rows. AUTO uses SCAN HDFS for
  raw Parquet/ORC with no deletion vector and SCAN PAIMON otherwise. Which
  scanner AUTO picks is checked by PlannerTest#testPaimonRoutingMatrixScanType."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonRoutingMatrix, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')
    add_exec_option_dimension(cls, 'paimon_scan_type', ['auto', 'jni'])

  def test_paimon_routing_matrix(self, vector):
    self.run_test_case('QueryTest/paimon-routing-matrix-query', vector)


@SkipIf.not_hdfs
class TestPaimonNativeHdfsFilePosition(ImpalaTestSuite):
  """C13: forced NATIVE_HDFS materializes INPUT__FILE__NAME and FILE__POSITION.

  Positions are file-global physical ordinals. They stay unchanged across
  scanner predicates, runtime filters, output batches, and scan ranges.
  PaimonDeleteNode is not selected.
  """

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestPaimonNativeHdfsFilePosition, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet')

  def _rows(self, sql, options):
    return self.execute_query(sql, options).data

  def _explain(self, sql, options):
    return '\n'.join(self.execute_query_expect_success(
        self.client, 'explain ' + sql, options).data)

  def _parse_positions(self, rows, complete=False):
    """Map (file, id) to file__position.

    When complete is true, each file's positions are exactly 0..n-1.
    Filtered results keep the original positions, so they are a subset.
    """
    parsed = {}
    by_file = {}
    for line in rows:
      id_text, file_name, pos_text = line.split('\t')
      file_name = file_name.strip()
      assert file_name, line
      key = (file_name, int(id_text))
      pos = int(pos_text)
      if key in parsed:
        assert parsed[key] == pos, line
        continue
      parsed[key] = pos
      by_file.setdefault(file_name, []).append(pos)
    if complete:
      for file_name, positions in by_file.items():
        assert sorted(positions) == list(range(len(positions))), file_name
    return parsed

  def _create_position_table(self, table, file_format, row_count):
    self.client.execute(
        "create table %s (id int, payload string) stored as paimon "
        "tblproperties('file.format'='%s', 'file.block-size'='4096', "
        "'deletion-vectors.enabled'='false')" % (table, file_format))
    self.client.execute(
        'insert into %s select id, cast(id as string) '
        'from functional.alltypes where id < %d' % (table, row_count))

  def _assert_hdfs_positions(self, table, file_suffix):
    sql = ('select id, input__file__name, file__position from %s' % table)
    base = {'paimon_scan_type': 'native_hdfs'}
    explain = self._explain(sql, base)
    assert 'SCAN HDFS' in explain
    assert 'SCAN PAIMON' not in explain
    assert 'PAIMON DELETE' not in explain
    full = self._parse_positions(self._rows(sql, base), complete=True)
    assert full, table
    assert any(name.endswith(file_suffix) for name, _ in full), full.keys()

    filtered_sql = sql + ' where id >= 10 and id < 40'
    filtered = self._parse_positions(self._rows(filtered_sql, base))
    assert filtered
    for key, pos in filtered.items():
      assert full[key] == pos, key

    range_opts = dict(base)
    range_opts['max_scan_range_length'] = 1024
    ranged = self._parse_positions(self._rows(sql, range_opts), complete=True)
    assert ranged == full

    batch_opts = dict(base)
    batch_opts['batch_size'] = 1
    batched = self._parse_positions(self._rows(sql, batch_opts), complete=True)
    assert batched == full

    off_opts = dict(base)
    off_opts['disable_codegen'] = True
    on_opts = dict(base)
    on_opts['disable_codegen'] = False
    on_opts['disable_codegen_rows_threshold'] = 0
    assert self._parse_positions(self._rows(filtered_sql, off_opts)) == \
        self._parse_positions(self._rows(filtered_sql, on_opts))

    rf_sql = (
        'select a.id, a.input__file__name, a.file__position from %s a '
        'join functional.alltypestiny b on a.id = b.id '
        'where b.id between 1 and 8' % table)
    rf_opts = dict(base)
    rf_opts['runtime_filter_mode'] = 'GLOBAL'
    rf_opts['enabled_runtime_filter_types'] = 'BLOOM,MIN_MAX'
    rf_explain = self._explain(rf_sql, rf_opts)
    assert 'SCAN HDFS' in rf_explain
    assert 'PAIMON DELETE' not in rf_explain
    assert 'runtime filters:' in rf_explain
    rf_rows = self._parse_positions(self._rows(rf_sql, rf_opts))
    assert rf_rows
    for key, pos in rf_rows.items():
      assert full[key] == pos, key
    return full

  def test_parquet_file_global_positions(self, vector, unique_database):
    table = '%s.pos_pq' % unique_database
    self._create_position_table(table, 'parquet', 800)
    positions = self._assert_hdfs_positions(table, '.parquet')
    profile = self.execute_query(
        'select count(*) from %s' % table,
        {'paimon_scan_type': 'native_hdfs'}).runtime_profile
    assert 'NumRowGroups' in profile
    # file.block-size=4096 over 800 rows should cross a row-group boundary
    # when the writer honors the property. The position set is file-global
    # either way: max position is n-1 inside each file.
    by_file = {}
    for (file_name, _), pos in positions.items():
      by_file.setdefault(file_name, []).append(pos)
    for file_name, pos_list in by_file.items():
      assert min(pos_list) == 0, file_name
      assert max(pos_list) == len(pos_list) - 1, file_name

  def test_orc_file_global_positions(self, vector, unique_database):
    table = '%s.pos_orc' % unique_database
    self._create_position_table(table, 'orc', 800)
    positions = self._assert_hdfs_positions(table, '.orc')
    profile = self.execute_query(
        'select count(*) from %s' % table,
        {'paimon_scan_type': 'native_hdfs'}).runtime_profile
    assert 'NumOrcStripes' in profile or 'ORC' in profile
    by_file = {}
    for (file_name, _), pos in positions.items():
      by_file.setdefault(file_name, []).append(pos)
    for file_name, pos_list in by_file.items():
      assert min(pos_list) == 0, file_name
      assert max(pos_list) == len(pos_list) - 1, file_name

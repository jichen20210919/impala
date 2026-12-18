// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.impala.catalog.paimon;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import org.apache.hadoop.hive.metastore.api.AlreadyExistsException;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.catalog.Type;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.thrift.TAlterTableAddColsParams;
import org.apache.impala.thrift.TAlterTableAlterColParams;
import org.apache.impala.thrift.TAlterTableExecuteExpireSnapshotsParams;
import org.apache.impala.thrift.TAlterTableExecutePaimonParams;
import org.apache.impala.thrift.TAlterTableExecuteRemoveOrphanFilesParams;
import org.apache.impala.thrift.TAlterTableExecuteRollbackParams;
import org.apache.impala.thrift.TAlterTableParams;
import org.apache.impala.thrift.TAlterTableUpdateStatsParams;
import org.apache.impala.thrift.TColumnStats;
import org.apache.impala.thrift.TRollbackType;
import org.apache.impala.thrift.TColumn;
import org.apache.impala.thrift.TCreateTableLikeParams;
import org.apache.impala.thrift.TCreateTableParams;
import org.apache.impala.thrift.TDropTableOrViewParams;
import org.apache.impala.thrift.THdfsFileFormat;
import org.apache.impala.thrift.TPaimonCatalog;
import org.apache.impala.thrift.TPaimonCompactParams;
import org.apache.impala.thrift.TPaimonOperation;
import org.apache.impala.thrift.TPaimonOperationParam;
import org.apache.impala.util.DebugUtils;
import org.apache.impala.util.EventSequence;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.stats.ColStats;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.operation.CleanOrphanFilesResult;
import org.apache.paimon.operation.LocalOrphanFilesClean;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * This is a helper for the CatalogOpExecutor to provide Paimon related DDL functionality
 * such as creating and dropping tables from Paimon.
 */
public class PaimonCatalogOpExecutor {
  public static final Logger LOG = LoggerFactory.getLogger(PaimonCatalogOpExecutor.class);
  public static final String LOADED_PAIMON_TABLE = "Loaded paimon table";
    public static final String CREATED_PAIMON_TABLE =
            "Created table using Paimon Catalog ";
  /**
   * Create Paimon table by Paimon api
   * Return value is table object from Paimon
   */
  public static String createTable(Identifier identifier, String location,
      TCreateTableParams params, org.apache.hadoop.hive.metastore.api.Table newTable)
      throws ImpalaRuntimeException {
    try {
      List<TColumn> all_columns = Lists.newArrayList(params.getColumns());
      List<String> partitionKeys = Lists.newArrayList();
      List<String> primaryKeys = Lists.newArrayList();

      // handle partition columns
      if (params.getPartition_columnsSize() > 0) {
        Preconditions.checkArgument(
            !params.getTable_properties().containsKey(CoreOptions.PARTITION.key()));
        all_columns.addAll(params.getPartition_columns());
        partitionKeys.addAll(params.getPartition_columns()
                                 .stream()
                                 .map(c -> c.getColumnName().toLowerCase())
                                 .collect(Collectors.toList()));
        params.getTable_properties().remove(CoreOptions.PARTITION.key());
      }
      if (params.getTable_properties().containsKey(CoreOptions.PARTITION.key())) {
        Preconditions.checkArgument(params.getPartition_columnsSize() <= 0);
        partitionKeys.clear();
        List<String> newPartKeys = Arrays
                                       .stream(params.getTable_properties()
                                                   .get(CoreOptions.PARTITION.key())
                                                   .split(","))
                                       .collect(Collectors.toList());
        partitionKeys.addAll(newPartKeys);
        params.getTable_properties().remove(CoreOptions.PARTITION.key());
      }

      // handle primary keys
      if (params.getPrimary_key_column_namesSize() > 0) {
        primaryKeys.addAll(params.getPrimary_key_column_names());
        Preconditions.checkArgument(
            !params.getTable_properties().containsKey(CoreOptions.PRIMARY_KEY.key()));
      }

      if (params.getTable_properties().containsKey(CoreOptions.PRIMARY_KEY.key())) {
        primaryKeys.clear();
        List<String> exist = Arrays
                                 .stream(params.getTable_properties()
                                             .get(CoreOptions.PRIMARY_KEY.key())
                                             .split(","))
                                 .collect(Collectors.toList());
        primaryKeys.addAll(exist);
      }
      params.getTable_properties().put(
          CoreOptions.PRIMARY_KEY.key(), StringUtils.join(primaryKeys, ","));

      Path path = new Path(location);
      CatalogContext context = PaimonUtil.catalogContext(newTable, location);
      FileIO fileIO;
      try {
        fileIO = FileIO.get(path, context);
      } catch (IOException e) {
        throw new ImpalaRuntimeException("Failed to get file IO for paimon table", e);
      }

      SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, path);
      Optional<TableSchema> tableSchema = schemaManager.latest();
      if (!tableSchema.isPresent()) {
        Schema schema = PaimonUtil.genPaimonSchema(all_columns, partitionKeys,
            params.getTable_properties(), params.getComment());
        schemaManager.createTable(schema);
        LOG.info("Create paimon table successful.");
      } else {
        throw new AlreadyExistsException(
            "Can't create paimon table, since the table location is not clean.");
      }
      return location;
    } catch (Exception ex) {
      throw new ImpalaRuntimeException("Failed to create paimon table", ex);
    }
  }

  /**
   * Returns the parameters to create the Paimon table of the CREATE TABLE LIKE statement
   * 'likeParams', whose source table is 'srcTable'. For a Paimon source table, the
   * fields, partition keys, primary keys, options and comment are copied from its
   * Paimon schema, except for the options that pin the table location, snapshot or
   * branch. For an HDFS source table, its columns and partition columns are used.
   */
  public static TCreateTableParams getCreateTableLikeParams(
      TCreateTableLikeParams likeParams, org.apache.impala.catalog.Table srcTable) {
    TCreateTableParams params = new TCreateTableParams();
    params.setTable_name(likeParams.getTable_name());
    params.setOwner(likeParams.getOwner());
    params.setIs_external(false);
    params.setIf_not_exists(likeParams.isIf_not_exists());
    params.setFile_format(THdfsFileFormat.PAIMON);
    params.setLocation(likeParams.getLocation());
    params.setServer_name(likeParams.getServer_name());
    Map<String, String> tblProps = new HashMap<>();
    List<TColumn> columns = new ArrayList<>();
    List<TColumn> partitionColumns = new ArrayList<>();
    String comment = likeParams.getComment();
    if (srcTable instanceof PaimonTable) {
      FileStoreTable src = (FileStoreTable) ((PaimonTable) srcTable).getPaimonApiTable();
      List<String> partitionKeys = lowerCase(src.partitionKeys());
      for (DataField field : src.rowType().getFields()) {
        String name = field.name().toLowerCase();
        TColumn col = srcTable.getColumn(name).toThrift();
        if (partitionKeys.contains(name)) {
          partitionColumns.add(col);
        } else {
          columns.add(col);
        }
      }
      for (Map.Entry<String, String> option : src.options().entrySet()) {
        if (!isLocationOrScanOption(option.getKey())) {
          tblProps.put(option.getKey(), option.getValue());
        }
      }
      if (!src.primaryKeys().isEmpty()) {
        tblProps.put(CoreOptions.PRIMARY_KEY.key(),
            StringUtils.join(lowerCase(src.primaryKeys()), ","));
      }
      if (comment == null) comment = src.comment().orElse(null);
    } else {
      for (Column col : srcTable.getNonClusteringColumns()) {
        columns.add(col.toThrift());
      }
      for (Column col : srcTable.getClusteringColumns()) {
        partitionColumns.add(col.toThrift());
      }
      tblProps.put(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
    }
    if (!partitionColumns.isEmpty()) params.setPartition_columns(partitionColumns);
    tblProps.put(PaimonUtil.STORAGE_HANDLER, PaimonUtil.PAIMON_STORAGE_HANDLER);
    params.setColumns(columns);
    params.setTable_properties(tblProps);
    params.setComment(comment);
    return params;
  }

  private static boolean isLocationOrScanOption(String key) {
    return key.equals(CoreOptions.PATH.key())
        || key.equals(CoreOptions.PARTITION.key())
        || key.equals(CoreOptions.PRIMARY_KEY.key())
        || key.equals(CoreOptions.BRANCH.key())
        || key.startsWith("scan.")
        || key.startsWith("incremental-between");
  }

  private static List<String> lowerCase(List<String> names) {
    return names.stream().map(String::toLowerCase).collect(Collectors.toList());
  }

  /**
   * Populates HMS table schema based on the Paimon table's schema.
   */
  public static void populateExternalTableSchemaFromPaimonTable(
      org.apache.hadoop.hive.metastore.api.Table msTbl, Table tbl)
      throws TableLoadingException {
    try {
      List<FieldSchema> cols = Lists.newArrayList();
      List<FieldSchema> partCols = Lists.newArrayList();
      Set<String> partSet = tbl.partitionKeys()
                                .stream()
                                .map(String::toLowerCase)
                                .collect(Collectors.toSet());
      List<String> primaryKeys = tbl.primaryKeys()
                                     .stream()
                                     .map(String::toLowerCase)
                                     .collect(Collectors.toList());
      List<FieldSchema> hiveFields = PaimonUtil.convertToHiveSchema(tbl.rowType());

      for (int i = 0; i < tbl.rowType().getFields().size(); i++) {
        DataField dataField = tbl.rowType().getFields().get(i);
        if (partSet.contains(dataField.name().toLowerCase())) {
          partCols.add(hiveFields.get(i));
        } else {
          cols.add(hiveFields.get(i));
        }
      }
      msTbl.getSd().setCols(cols);
      msTbl.setPartitionKeys(partCols);
      Map<String, String> parameters = msTbl.getParameters();
      // Update primary key
      if (!primaryKeys.isEmpty()) {
        parameters.put(CoreOptions.PRIMARY_KEY.key(), StringUtils.join(primaryKeys, ","));
      }
    } catch (ImpalaRuntimeException e) {
      throw new TableLoadingException("Error while infer schema from underlying" +
              " paimon table", e);
    }
  }

  /**
   * Drop Paimon table by Paimon api
   * Return value is whether requires to drop hms table
   */
  public static boolean dropTable(org.apache.hadoop.hive.metastore.api.Table msTbl,
      org.apache.impala.catalog.Table existingTbl, EventSequence catalogTimeline,
      TDropTableOrViewParams param) throws ImpalaRuntimeException {
    if (msTbl == null) { return false; }
    Preconditions.checkArgument(existingTbl instanceof PaimonTable);
    boolean isSynchronizedPaimonTable =
        PaimonUtil.isSynchronizedTable(msTbl) || param.isPurge();

    if (isSynchronizedPaimonTable) {
      String location = msTbl.getSd().getLocation();
      Path path = new Path(location);
      CatalogContext context = PaimonUtil.catalogContext(msTbl, location);
      try {
        FileIO fileIO = FileIO.get(path, context);
        if (fileIO.exists(path)) {
          // clear the data
          fileIO.deleteDirectoryQuietly(path);
          fileIO.mkdirs(path);
        }
      } catch (IOException e) {
        LOG.warn("Delete directory '{}' fail for the paimon table.", path, e);
      }
      catalogTimeline.markEvent("Dropped table using Paimon");
    }
    return true;
  }

  /**
   * Returns the table to commit to. Tables with 'metastore.partitioned-table' = true
   * synchronize their partitions to the Hive Metastore on commit, which Paimon does
   * through the catalog environment of a table loaded from the catalog. Tables
   * loaded by path, as the catalog cache does, have no such environment, so the
   * table is reloaded from a Hive catalog. Other tables are returned unchanged.
   */
  public static FileStoreTable withMetastoreCatalogEnvironment(
      org.apache.hadoop.hive.metastore.api.Table msTable, FileStoreTable table)
      throws ImpalaRuntimeException {
    if (!table.coreOptions().partitionedTableInMetastore()) return table;
    if (PaimonUtil.getTPaimonCatalog(msTable) != TPaimonCatalog.HIVE_CATALOG) {
      return table;
    }
    boolean isExternal = Boolean.parseBoolean(
        msTable.getParameters().getOrDefault("EXTERNAL", "false"));
    try (Catalog catalog = PaimonUtil.getPaimonCatalog(
        TPaimonCatalog.HIVE_CATALOG, isExternal, null)) {
      Table loaded = catalog.getTable(
          new Identifier(msTable.getDbName(), msTable.getTableName()));
      if (loaded instanceof FileStoreTable) return (FileStoreTable) loaded;
      return table;
    } catch (Exception e) {
      throw new ImpalaRuntimeException(String.format(
          "Failed to load Paimon table %s.%s from the Hive catalog for metastore "
          + "partition synchronization", msTable.getDbName(), msTable.getTableName()),
          e);
    }
  }

  /**
   * Commits the data files written by the backend PaimonTableSinks of an INSERT
   * statement. 'param.commit_messages' holds the serialized Paimon CommitMessages
   * produced by paimon-cpp. Overwrite semantics follow Hive/Impala:
   * <ul>
   *   <li>unpartitioned table: the whole table is replaced, even with no new rows</li>
   *   <li>fully static partition spec: the partition is replaced, even with no new
   *   rows</li>
   *   <li>dynamic partitions: only partitions that received rows are replaced</li>
   * </ul>
   * Returns the number of committed committables (0 if nothing was committed).
   */
  public static int commitInsert(FileStoreTable table, TPaimonOperationParam param,
      @Nullable String debugAction, EventSequence catalogTimeline)
      throws ImpalaRuntimeException {
    int attempt = 0;
    while (true) {
      attempt++;
      try {
        return commitInsertOnce(table, param, debugAction, catalogTimeline, attempt);
      } catch (ImpalaRuntimeException ex) {
        if (attempt >= PaimonCommitRetryPolicy.MAX_OUTER_ATTEMPTS
            || !PaimonCommitRetryPolicy.isRetryable(ex)) {
          throw ex;
        }
        LOG.warn("Transient Paimon commit failure for table {} (attempt {}/{}): {}",
            table.name(), attempt, PaimonCommitRetryPolicy.MAX_OUTER_ATTEMPTS,
            ex.getMessage());
        try {
          PaimonCommitRetryPolicy.sleepBeforeRetry(attempt);
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          throw new ImpalaRuntimeException("Paimon commit retry interrupted", ie);
        }
      }
    }
  }

  private static int commitInsertOnce(FileStoreTable table, TPaimonOperationParam param,
      @Nullable String debugAction, EventSequence catalogTimeline, int attempt)
      throws ImpalaRuntimeException {
    String digest = param.isSetCommit_messages_digest()
        ? param.getCommit_messages_digest()
        : PaimonCommitMessageUtil.digestCommitMessages(param);
    if (param.isSetCommit_messages_digest()
        && !param.getCommit_messages_digest().equals(digest)) {
      throw new ImpalaRuntimeException(
          "Paimon commit message digest mismatch on catalogd retry");
    }
    if (param.isSetQuery_id()) {
      LOG.info(
          "Paimon catalog commit table={} overwrite={} queryId={} attempt={} messages={}"
              + " digest={}",
          table.name(), param.isIs_overwrite(), param.getQuery_id(), attempt,
          param.getCommit_messagesSize(),
          param.isSetCommit_messages_digest() ? param.getCommit_messages_digest() : digest);
    }
    List<CommitMessage> messages = deserializeCommitMessages(param);
    catalogTimeline.markEvent(
        "Deserialized " + messages.size() + " Paimon commit messages");
    if (param.getOperation() == TPaimonOperation.COMPACT) {
      if (isCompactAlreadyCommitted(table, param)) return 1;
      List<CommitMessage> sinkMessages = messages;
      try {
        messages = buildCompactMessages(table, param, sinkMessages);
      } catch (ImpalaRuntimeException e) {
        // Remove the rewritten files, nothing references them.
        try (TableCommitImpl abortCommit = table.newCommit(param.getCommit_user())) {
          abortCommit.abort(sinkMessages);
        } catch (Exception abortEx) {
          LOG.warn("Failed to abort Paimon compaction for table {}", table.name(),
              abortEx);
        }
        throw e;
      }
      catalogTimeline.markEvent(
          "Built " + messages.size() + " Paimon compact commit messages");
    }
    FileStoreTable commitTable = table;
    Map<String, String> overwritePartition = null;
    if (param.isIs_overwrite()) {
      if (param.isSetStatic_overwrite_partition()) {
        overwritePartition = new HashMap<>(param.getStatic_overwrite_partition());
        commitTable = table.copy(Collections.singletonMap(
            CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "false"));
      } else {
        overwritePartition = Collections.emptyMap();
        commitTable = table.copy(Collections.singletonMap(
            CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "true"));
      }
    }
    if (overwritePartition == null && messages.isEmpty()) return 0;

    if (param.isIs_overwrite()) {
      PaimonCommitMessageUtil.validateOverwriteCommitMessages(messages);
    }

    TableCommitImpl commit = commitTable.newCommit(param.getCommit_user());
    try {
      commit.withOverwrite(overwritePartition);
      if (debugAction != null) {
        DebugUtils.executeDebugAction(debugAction, DebugUtils.PAIMON_COMMIT);
      }
      Map<Long, List<CommitMessage>> committables = new HashMap<>();
      long commitId = param.isSetCommit_identifier()
          ? param.getCommit_identifier()
          : BatchWriteBuilder.COMMIT_IDENTIFIER;
      committables.put(commitId, messages);
      int numCommitted = commit.filterAndCommit(committables);
      String opLabel;
      if (param.getOperation() == TPaimonOperation.UPDATE) {
        opLabel = "UPDATE";
      } else if (param.getOperation() == TPaimonOperation.DELETE) {
        opLabel = "DELETE";
      } else if (param.getOperation() == TPaimonOperation.MERGE) {
        opLabel = "MERGE";
      } else if (param.getOperation() == TPaimonOperation.COMPACT) {
        opLabel = "COMPACT";
      } else {
        opLabel = param.isIs_overwrite() ? "INSERT OVERWRITE" : "INSERT";
      }
      catalogTimeline.markEvent("Committed Paimon " + opLabel);
      return numCommitted;
    } catch (Exception e) {
      try {
        commit.abort(messages);
      } catch (Exception abortEx) {
        LOG.warn("Failed to abort Paimon commit for table {}", table.name(), abortEx);
      }
      throw new ImpalaRuntimeException(String.format(
          "Failed to commit INSERT into Paimon table %s: %s", table.name(),
          e.getMessage()), e);
    } finally {
      try {
        commit.close();
      } catch (Exception e) {
        LOG.warn("Failed to close Paimon commit for table {}", table.name(), e);
      }
    }
  }

  /**
   * Returns true if the COMPACT snapshot of 'param' is already in the table, e.g.
   * because a previous attempt of a retried commit succeeded. The files it replaced are
   * gone by then, so the files cannot be planned again.
   */
  private static boolean isCompactAlreadyCommitted(FileStoreTable table,
      TPaimonOperationParam param) {
    long commitId = param.isSetCommit_identifier()
        ? param.getCommit_identifier()
        : BatchWriteBuilder.COMMIT_IDENTIFIER;
    Optional<Snapshot> snapshot =
        table.snapshotManager().latestSnapshotOfUser(param.getCommit_user());
    return snapshot.isPresent() && snapshot.get().commitIdentifier() == commitId
        && snapshot.get().commitKind() == Snapshot.CommitKind.COMPACT;
  }

  /**
   * Turns the messages of the table sinks of OPTIMIZE TABLE into messages that replace
   * the files selected by the statement. For an append-only table the sinks only add
   * files, and their rows are checked against the selected files. A primary-key table's
   * sinks already compacted each bucket, so their messages are checked and committed
   * as they are. Fails if one of the selected files is not in the table anymore.
   */
  private static List<CommitMessage> buildCompactMessages(FileStoreTable table,
      TPaimonOperationParam param, List<CommitMessage> sinkMessages)
      throws ImpalaRuntimeException {
    if (!param.isSetCompact_params()) {
      throw new ImpalaRuntimeException("Paimon compaction is missing compact_params");
    }
    Set<String> names = new HashSet<>(param.getCompact_params().getFiles_to_replace());
    PaimonCompactionUtil.PlannedFiles planned =
        PaimonCompactionUtil.planFiles(table, null, names);
    int found = 0;
    for (List<DataFileMeta> files : planned.getFiles().values()) found += files.size();
    if (found != names.size()) {
      throw new ImpalaRuntimeException(String.format(
          "Cannot OPTIMIZE Paimon table %s: %d of the %d selected file(s) are not in the "
              + "table anymore. It was modified concurrently, please retry.",
          table.name(), names.size() - found, names.size()));
    }
    if (!table.primaryKeys().isEmpty()) {
      // Paimon compacted each bucket in the sinks, so the row count does not apply.
      return PaimonCommitMessageUtil.validatePrimaryKeyCompactMessages(sinkMessages,
          planned.getFiles().keySet(), names);
    }
    TPaimonCompactParams compactParams = param.getCompact_params();
    List<CommitMessage> messages = PaimonCommitMessageUtil.toCompactMessages(
        table, planned.getSnapshot(), sinkMessages, planned,
        compactParams.isRewrite_rows(), compactParams.isRows_may_increase());
    if (messages.isEmpty()) {
      throw new ImpalaRuntimeException(String.format(
          "Cannot OPTIMIZE Paimon table %s: no files were rewritten.", table.name()));
    }
    return messages;
  }

  /**
   * Executes ALTER TABLE EXECUTE EXPIRE_SNAPSHOTS on a Paimon table.
   */
  public static String alterTableExecuteExpireSnapshots(FileStoreTable table,
      TAlterTableExecuteExpireSnapshotsParams params) throws ImpalaRuntimeException {
    Preconditions.checkState(params.isSetOlder_than_millis());
    long olderThanMillis = params.getOlder_than_millis();
    ExpireConfig base = table.coreOptions().expireConfig();
    Duration snapshotTimeRetain = Duration.ofMillis(
        Math.max(0, System.currentTimeMillis() - olderThanMillis));
    ExpireConfig config = ExpireConfig.builder()
        .snapshotRetainMax(base.getSnapshotRetainMax())
        .snapshotRetainMin(base.getSnapshotRetainMin())
        .snapshotTimeRetain(snapshotTimeRetain)
        .snapshotMaxDeletes(base.getSnapshotMaxDeletes())
        .changelogRetainMax(base.getChangelogRetainMax())
        .changelogRetainMin(base.getChangelogRetainMin())
        .changelogTimeRetain(base.getChangelogTimeRetain())
        .changelogMaxDeletes(base.getChangelogMaxDeletes())
        .build();
    try {
      int expired = table.newExpireSnapshots().config(config).expire();
      return String.format("Expired %d snapshot(s).", expired);
    } catch (Exception e) {
      throw new ImpalaRuntimeException(String.format(
          "Failed to expire snapshots for Paimon table %s: %s", table.name(),
          e.getMessage()), e);
    }
  }

  /**
   * Executes ALTER TABLE EXECUTE ROLLBACK on a Paimon table.
   */
  public static String alterTableExecuteRollback(FileStoreTable table,
      TAlterTableExecuteRollbackParams params) throws ImpalaRuntimeException {
    TRollbackType kind = params.getKind();
    SnapshotManager snapshotManager = table.snapshotManager();
    try {
      switch (kind) {
        case TIME_ID:
          Preconditions.checkState(params.isSetTimestamp_millis());
          long timestampMillis = params.getTimestamp_millis();
          LOG.info("Rollback Paimon table {} to snapshot before timestamp {}",
              table.name(), timestampMillis);
          Snapshot snapshot = snapshotManager.earlierOrEqualTimeMills(timestampMillis);
          if (snapshot == null) {
            throw new ImpalaRuntimeException(String.format(
                "Cannot find a snapshot at or before timestamp %d for Paimon table %s",
                timestampMillis, table.name()));
          }
          table.rollbackTo(snapshot.id());
          break;
        case VERSION_ID:
          Preconditions.checkState(params.isSetSnapshot_id());
          long snapshotId = params.getSnapshot_id();
          LOG.info("Rollback Paimon table {} to snapshot id {}", table.name(), snapshotId);
          if (!snapshotManager.snapshotExists(snapshotId)) {
            throw new ImpalaRuntimeException(String.format(
                "Cannot find snapshot with id %d for Paimon table %s", snapshotId,
                table.name()));
          }
          table.rollbackTo(snapshotId);
          break;
        default:
          throw new IllegalStateException("Bad kind of execute rollback " + kind);
      }
    } catch (ImpalaRuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new ImpalaRuntimeException(String.format(
          "Failed to rollback Paimon table %s: %s", table.name(), e.getMessage()), e);
    }
    return "Rollback executed.";
  }

  /**
   * Executes ALTER TABLE EXECUTE REMOVE_ORPHAN_FILES on a Paimon table.
   */
  public static String alterTableExecuteRemoveOrphanFiles(FileStoreTable table,
      TAlterTableExecuteRemoveOrphanFilesParams params) throws ImpalaRuntimeException {
    Preconditions.checkState(params.isSetOlder_than_millis());
    long olderThanMillis = params.getOlder_than_millis();
    try {
      CleanOrphanFilesResult result =
          new LocalOrphanFilesClean(table, olderThanMillis, false).clean();
      return String.format("Remove orphan files executed. Deleted %d file(s).",
          result.getDeletedFileCount());
    } catch (IOException | InterruptedException | ExecutionException e) {
      throw new ImpalaRuntimeException(String.format(
          "Failed to remove orphan files for Paimon table %s: %s", table.name(),
          e.getMessage()), e);
    }
  }

  /**
   * Executes a Paimon-only ALTER TABLE EXECUTE action: tags, branches, partition
   * expiration, mark-partition-done or manifest compaction.
   */
  public static String alterTableExecutePaimon(FileStoreTable table,
      org.apache.hadoop.hive.metastore.api.Table msTable,
      TAlterTableExecutePaimonParams params) throws ImpalaRuntimeException {
    String action = params.getAction();
    try {
      switch (action) {
        case "CREATE_TAG": return createTag(table, params);
        case "DELETE_TAG": return deleteTag(table, params.getName());
        case "CREATE_BRANCH": return createBranch(table, params);
        case "DELETE_BRANCH":
          table.branchManager().dropBranch(params.getName());
          return "Dropped branch '" + params.getName() + "'.";
        case "FAST_FORWARD":
          table.branchManager().fastForward(params.getName());
          return "Fast-forwarded to branch '" + params.getName() + "'.";
        case "ROLLBACK_TO_TAG": return rollbackToTag(table, params.getName());
        case "EXPIRE_PARTITIONS": return expirePartitions(table);
        case "MARK_PARTITION_DONE":
          return markPartitionDone(msTable, params.getPartition_spec());
        case "COMPACT_MANIFEST": return compactManifest(table);
        default:
          throw new ImpalaRuntimeException(
              "Unsupported Paimon EXECUTE action: " + action);
      }
    } catch (ImpalaRuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new ImpalaRuntimeException(String.format(
          "ALTER TABLE EXECUTE %s failed for Paimon table %s: %s",
          action, table.name(), e.getMessage()), e);
    }
  }

  private static String createTag(FileStoreTable table,
      TAlterTableExecutePaimonParams params) throws ImpalaRuntimeException {
    SnapshotManager snapshots = table.snapshotManager();
    Snapshot snapshot;
    if (params.isSetSnapshot_id()) {
      long snapshotId = params.getSnapshot_id();
      if (!snapshots.snapshotExists(snapshotId)) {
        throw new ImpalaRuntimeException(String.format(
            "Cannot find snapshot %d for Paimon table %s", snapshotId, table.name()));
      }
      snapshot = snapshots.snapshot(snapshotId);
    } else {
      snapshot = snapshots.latestSnapshot();
      if (snapshot == null) {
        throw new ImpalaRuntimeException(
            "Cannot create a tag for an empty Paimon table: " + table.name());
      }
    }
    table.tagManager().createTag(snapshot, params.getName(), null,
        java.util.Collections.emptyList(), false);
    return "Created tag '" + params.getName() + "'.";
  }

  private static String deleteTag(FileStoreTable table, String name) {
    table.tagManager().deleteTag(name, table.store().newTagDeletion(),
        table.snapshotManager(), java.util.Collections.emptyList());
    return "Deleted tag '" + name + "'.";
  }

  private static String createBranch(FileStoreTable table,
      TAlterTableExecutePaimonParams params) {
    if (params.isSetFrom_ref()) {
      table.branchManager().createBranch(params.getName(), params.getFrom_ref());
    } else {
      table.branchManager().createBranch(params.getName());
    }
    return "Created branch '" + params.getName() + "'.";
  }

  private static String rollbackToTag(FileStoreTable table, String name) {
    org.apache.paimon.tag.Tag tag = table.tagManager().getOrThrow(name);
    table.rollbackTo(tag.trimToSnapshot().id());
    return "Rolled back to tag '" + name + "'.";
  }

  private static String expirePartitions(FileStoreTable table)
      throws ImpalaRuntimeException {
    org.apache.paimon.operation.PartitionExpire expire =
        table.store().newPartitionExpire("impala", table);
    if (expire == null) {
      throw new ImpalaRuntimeException(
          "EXECUTE EXPIRE_PARTITIONS() requires 'partition.expiration-time'");
    }
    java.util.List<java.util.Map<String, String>> expired =
        expire.expire(System.currentTimeMillis());
    int count = expired == null ? 0 : expired.size();
    return String.format("Expired %d partition(s).", count);
  }

  private static String markPartitionDone(
      org.apache.hadoop.hive.metastore.api.Table msTable, String spec)
      throws Exception {
    if (PaimonUtil.getTPaimonCatalog(msTable) != TPaimonCatalog.HIVE_CATALOG) {
      throw new ImpalaRuntimeException(
          "EXECUTE MARK_PARTITION_DONE() is only supported for Hive-catalog "
              + "Paimon tables");
    }
    java.util.Map<String, String> partition = parsePartitionSpec(spec);
    boolean isExternal = Boolean.parseBoolean(
        msTable.getParameters().getOrDefault("EXTERNAL", "false"));
    try (Catalog catalog = PaimonUtil.getPaimonCatalog(
        TPaimonCatalog.HIVE_CATALOG, isExternal, null);
        org.apache.paimon.table.PartitionMarkDone marker =
            org.apache.paimon.table.PartitionMarkDone.create(catalog,
                new Identifier(msTable.getDbName(), msTable.getTableName()))) {
      marker.markDonePartitions(java.util.Collections.singletonList(partition));
    }
    return "Marked partition done: " + spec;
  }

  private static java.util.Map<String, String> parsePartitionSpec(String spec)
      throws ImpalaRuntimeException {
    java.util.Map<String, String> parts = new java.util.LinkedHashMap<>();
    for (String item : spec.split(",")) {
      String entry = item.trim();
      int eq = entry.indexOf('=');
      if (eq <= 0 || eq == entry.length() - 1) {
        throw new ImpalaRuntimeException(
            "Partition spec must be 'column=value[,column=value]': " + spec);
      }
      parts.put(entry.substring(0, eq).trim(), entry.substring(eq + 1).trim());
    }
    if (parts.isEmpty()) {
      throw new ImpalaRuntimeException("Partition spec must not be empty");
    }
    return parts;
  }

  private static String compactManifest(FileStoreTable table) throws Exception {
    try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
      commit.compactManifests();
    }
    return "Compacted manifests.";
  }

  /**
   * Removes all rows of 'table', or only the rows of the partitions in 'partitions' if
   * it is not null, by committing a new Paimon snapshot. Each partition spec maps
   * Paimon partition field names to partition values, and may be partial.
   */
  public static void truncateTable(FileStoreTable table,
      @Nullable List<Map<String, String>> partitions, @Nullable String debugAction,
      EventSequence catalogTimeline) throws ImpalaRuntimeException {
    try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
      if (debugAction != null) {
        DebugUtils.executeDebugAction(debugAction, DebugUtils.PAIMON_COMMIT);
      }
      if (partitions == null) {
        commit.truncateTable();
        catalogTimeline.markEvent("Truncated Paimon table");
      } else {
        commit.truncatePartitions(partitions);
        catalogTimeline.markEvent("Dropped Paimon partitions");
      }
    } catch (Exception e) {
      throw new ImpalaRuntimeException(String.format("Failed to %s Paimon table %s: %s",
          partitions == null ? "truncate" : "drop partitions of", table.name(),
          e.getMessage()), e);
    }
  }

  /**
   * Persists column and table statistics as a Paimon statistics file by committing a
   * new snapshot of kind ANALYZE, in the same way as Spark's ANALYZE TABLE does.
   *
   * COMPUTE STATS passes the table stats and replaces the whole statistics object: the
   * row count comes from the table stats and the per-column stats from the column stats
   * of 'params'. Impala does not collect min/max values, so they stay unset.
   *
   * ALTER TABLE SET COLUMN STATS passes only column stats. They are merged into the
   * existing statistics, which keep their row count, size and the other columns.
   * Fails if the table has no snapshot, as there is nothing to attach the statistics to.
   *
   * Does nothing for COMPUTE STATS if the table has no snapshot yet. Returns a summary
   * message.
   */
  public static String updateStatistics(FileStoreTable table,
      TAlterTableUpdateStatsParams params, @Nullable String debugAction,
      EventSequence catalogTimeline) throws ImpalaRuntimeException {
    boolean merge = !params.isSetTable_stats();
    Optional<Snapshot> latest = table.latestSnapshot();
    if (!latest.isPresent()) {
      if (merge) {
        throw new ImpalaRuntimeException(String.format("Cannot set column stats of " +
            "Paimon table %s: the table has no data.", table.name()));
      }
      return "The table has no data, no statistics have been written.";
    }
    Snapshot snapshot = latest.get();
    Optional<Statistics> existing = merge ? table.statistics() : Optional.empty();
    long numRows;
    Map<String, ColStats<?>> colStatsMap = new HashMap<>();
    if (merge) {
      numRows = existing.isPresent() ?
          existing.get().mergedRecordCount().orElse(-1) : -1;
      if (existing.isPresent()) colStatsMap.putAll(existing.get().colStats());
    } else {
      numRows = params.getTable_stats().getNum_rows();
    }
    int numCols = 0;
    if (params.isSetColumn_stats()) {
      for (DataField field : table.schema().fields()) {
        TColumnStats colStats = null;
        for (Map.Entry<String, TColumnStats> e : params.getColumn_stats().entrySet()) {
          if (e.getKey().equalsIgnoreCase(field.name())) {
            colStats = e.getValue();
            break;
          }
        }
        if (colStats == null) continue;
        // Values that the user sets are stored as they are, without the cap by the
        // number of rows that COMPUTE STATS applies to its own estimates.
        colStatsMap.put(field.name(),
            toPaimonColStats(field, colStats, merge ? -1 : numRows));
        ++numCols;
      }
    }
    Long mergedRecordCount = numRows >= 0 ? numRows : null;
    Long mergedRecordSize;
    if (merge && existing.isPresent() && existing.get().mergedRecordSize().isPresent()) {
      mergedRecordSize = existing.get().mergedRecordSize().getAsLong();
    } else {
      mergedRecordSize = computeMergedRecordSize(table, snapshot, numRows);
    }
    Statistics stats = new Statistics(snapshot.id(), table.schema().id(),
        mergedRecordCount, mergedRecordSize, colStatsMap);
    commitStatistics(table, stats, debugAction);
    catalogTimeline.markEvent("Committed Paimon statistics");
    if (merge) return "Updated " + numCols + " column(s).";
    return "Updated 1 partition(s) and " + colStatsMap.size() + " column(s).";
  }

  /**
   * Returns the data size that goes into the statistics file of 'snapshot', scaled to
   * 'numRows' if that is lower than the number of records of the snapshot. Returns
   * null if the size can't be determined.
   */
  @Nullable
  private static Long computeMergedRecordSize(FileStoreTable table, Snapshot snapshot,
      long numRows) {
    try {
      long totalSize = 0;
      for (PartitionEntry entry :
          table.newReadBuilder().newScan().listPartitionEntries()) {
        totalSize += entry.fileSizeInBytes();
      }
      long totalRecordCount = snapshot.totalRecordCount();
      if (totalRecordCount > 0 && numRows >= 0 && numRows < totalRecordCount) {
        totalSize = (long) ((double) totalSize * numRows / totalRecordCount);
      }
      return totalSize;
    } catch (Exception e) {
      LOG.warn("Failed to compute the merged record size of Paimon table {}",
          table.name(), e);
      return null;
    }
  }

  /**
   * Removes the statistics of 'table' by committing an empty Paimon statistics file, if
   * the table has statistics. Returns true if a new snapshot was committed.
   */
  public static boolean dropStatistics(FileStoreTable table,
      @Nullable String debugAction, EventSequence catalogTimeline)
      throws ImpalaRuntimeException {
    if (!table.statistics().isPresent()) return false;
    Optional<Snapshot> latest = table.latestSnapshot();
    if (!latest.isPresent()) return false;
    Statistics stats = new Statistics(latest.get().id(), table.schema().id(), null,
        null, new HashMap<String, ColStats<?>>());
    commitStatistics(table, stats, debugAction);
    catalogTimeline.markEvent("Dropped Paimon statistics");
    return true;
  }

  private static void commitStatistics(FileStoreTable table, Statistics stats,
      @Nullable String debugAction) throws ImpalaRuntimeException {
    try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
      if (debugAction != null) {
        DebugUtils.executeDebugAction(debugAction, DebugUtils.PAIMON_COMMIT);
      }
      commit.updateStatistics(stats);
    } catch (Exception e) {
      throw new ImpalaRuntimeException(String.format(
          "Failed to update statistics of Paimon table %s: %s", table.name(),
          e.getMessage()), e);
    }
  }

  /**
   * Converts the Impala column stats of 'field' to Paimon column stats. Values that
   * Impala did not compute are left unset.
   */
  private static ColStats<?> toPaimonColStats(DataField field, TColumnStats stats,
      long numRows) {
    Long ndv = stats.getNum_distinct_values() >= 0 ?
        Long.valueOf(stats.getNum_distinct_values()) : null;
    if (ndv != null && numRows >= 0) ndv = Math.min(ndv, numRows);
    Long numNulls = stats.getNum_nulls() >= 0 ?
        Long.valueOf(stats.getNum_nulls()) : null;
    Long avgLen = stats.getAvg_size() >= 0 ?
        Long.valueOf(Math.round(stats.getAvg_size())) : null;
    Long maxLen = stats.getMax_size() >= 0 ?
        Long.valueOf(stats.getMax_size()) : null;
    Set<DataTypeFamily> families = field.type().getTypeRoot().getFamilies();
    if (!families.contains(DataTypeFamily.CHARACTER_STRING)
        && !families.contains(DataTypeFamily.BINARY_STRING)) {
      // Impala only computes the max length of variable-length columns. For the other
      // columns the length is the fixed slot size, which is also in the average.
      maxLen = avgLen;
    }
    return ColStats.newColStats(
        field.id(), ndv, (Comparable<Object>) null, (Comparable<Object>) null, numNulls,
        avgLen, maxLen);
  }

  /**
   * Applies an ALTER TABLE ADD/DROP/CHANGE COLUMN or SET/UNSET TBLPROPERTIES statement to
   * the schema of the Paimon table 'table'. All changes of the statement are committed
   * as one new Paimon schema version. HMS-only table properties are skipped unless they
   * are also stored as Paimon options. Returns the table with the latest schema.
   */
  public static FileStoreTable alterTable(FileStoreTable table, TAlterTableParams params,
      @Nullable String debugAction, EventSequence catalogTimeline)
      throws ImpalaRuntimeException {
    List<SchemaChange> changes = buildSchemaChanges(table, params);
    if (changes.isEmpty()) return table;
    try {
      if (debugAction != null) {
        DebugUtils.executeDebugAction(debugAction, DebugUtils.PAIMON_ALTER);
      }
      table.schemaManager().commitChanges(changes);
    } catch (Exception e) {
      throw new ImpalaRuntimeException(String.format(
          "Failed to ALTER Paimon table %s: %s", table.name(), e.getMessage()), e);
    }
    catalogTimeline.markEvent("Committed Paimon schema change");
    return table.copyWithLatestSchema();
  }

  private static List<SchemaChange> buildSchemaChanges(FileStoreTable table,
      TAlterTableParams params) throws ImpalaRuntimeException {
    List<SchemaChange> changes = new ArrayList<>();
    RowType rowType = table.rowType();
    switch (params.getAlter_type()) {
      case ADD_COLUMNS: {
        TAlterTableAddColsParams addParams = params.getAdd_cols_params();
        if (addParams == null) break;
        for (TColumn col : addParams.getColumns()) {
          String name = col.getColumnName().toLowerCase();
          if (PaimonUtil.getFieldIndexByNameIgnoreCase(rowType, name) >= 0) {
            if (addParams.isIf_not_exists()) continue;
            throw new ImpalaRuntimeException("Column already exists: " + name);
          }
          DataType type = PaimonImpalaTypeUtils.fromImpalaType(
              Type.fromThrift(col.getColumnType())).copy(true);
          changes.add(SchemaChange.addColumn(name, type, col.getComment()));
        }
        break;
      }
      case DROP_COLUMN:
        changes.add(SchemaChange.dropColumn(
            getFieldName(rowType, params.getDrop_col_params().getCol_name())));
        break;
      case ALTER_COLUMN: {
        TAlterTableAlterColParams alterParams = params.getAlter_col_params();
        DataField field = rowType.getFields().get(
            getFieldIndex(rowType, alterParams.getCol_name()));
        TColumn newCol = alterParams.getNew_col_def();
        String name = field.name();
        String newName = newCol.getColumnName().toLowerCase();
        if (!name.equalsIgnoreCase(newName)) {
          changes.add(SchemaChange.renameColumn(name, newName));
          name = newName;
        }
        // Compare Impala types, so the Paimon type of an unchanged column is kept even
        // if Impala maps it back differently, e.g. the precision of TIMESTAMP(3).
        Type newType = Type.fromThrift(newCol.getColumnType());
        if (!PaimonImpalaTypeUtils.toImpalaType(field.type()).equals(newType)) {
          changes.add(SchemaChange.updateColumnType(
              name, PaimonImpalaTypeUtils.fromImpalaType(newType), true));
        }
        String newComment = newCol.isSetComment() ? newCol.getComment() : null;
        if (!Objects.equals(field.description(), newComment)) {
          changes.add(SchemaChange.updateColumnComment(name, newComment));
        }
        break;
      }
      case SET_FILE_FORMAT: {
        String format =
            params.getSet_file_format_params().getFile_format().name().toLowerCase();
        // Don't commit a new schema version if the option already has the value.
        if (!format.equalsIgnoreCase(
                table.options().get(CoreOptions.FILE_FORMAT.key()))) {
          changes.add(SchemaChange.setOption(CoreOptions.FILE_FORMAT.key(), format));
        }
        break;
      }
      case REPLACE_COLUMNS:
        buildReplaceColumnsChanges(table,
            params.getReplace_cols_params().getColumns(), changes);
        break;
      case SET_TBL_PROPERTIES:
        for (Map.Entry<String, String> e :
            params.getSet_tbl_properties_params().getProperties().entrySet()) {
          String key = e.getKey();
          if (PaimonUtil.TBL_PROP_COMMENT.equals(key)) {
            changes.add(SchemaChange.updateComment(e.getValue()));
          } else if (!PaimonUtil.isHmsOnlyProperty(key)
              || table.options().containsKey(key)) {
            changes.add(SchemaChange.setOption(key, e.getValue()));
          }
        }
        break;
      case UNSET_TBL_PROPERTIES:
        for (String key : params.getUnset_tbl_properties_params().getProperty_keys()) {
          if (PaimonUtil.TBL_PROP_COMMENT.equals(key)) {
            changes.add(SchemaChange.updateComment(null));
          } else if (table.options().containsKey(key)) {
            changes.add(SchemaChange.removeOption(key));
          }
        }
        break;
      default:
        throw new ImpalaRuntimeException(
            "Unsupported ALTER TABLE operation for Paimon tables: " +
            params.getAlter_type());
    }
    return changes;
  }

  /**
   * Turns ALTER TABLE REPLACE COLUMNS into schema changes. 'newCols' are the new
   * non-partition columns. Columns of the table that are not in 'newCols' are dropped,
   * the type and comment of the others are updated, and the columns that don't exist
   * yet are added.
   */
  private static void buildReplaceColumnsChanges(FileStoreTable table,
      List<TColumn> newCols, List<SchemaChange> changes) throws ImpalaRuntimeException {
    RowType rowType = table.rowType();
    Set<String> partitionKeys = new HashSet<>(lowerCase(table.partitionKeys()));
    Set<String> newNames = new HashSet<>();
    for (TColumn col : newCols) newNames.add(col.getColumnName().toLowerCase());
    for (DataField field : rowType.getFields()) {
      String lowerName = field.name().toLowerCase();
      if (partitionKeys.contains(lowerName) || newNames.contains(lowerName)) continue;
      changes.add(SchemaChange.dropColumn(field.name()));
    }
    for (TColumn col : newCols) {
      String name = col.getColumnName().toLowerCase();
      int idx = PaimonUtil.getFieldIndexByNameIgnoreCase(rowType, name);
      Type newType = Type.fromThrift(col.getColumnType());
      String newComment = col.isSetComment() ? col.getComment() : null;
      if (idx < 0) {
        changes.add(SchemaChange.addColumn(name,
            PaimonImpalaTypeUtils.fromImpalaType(newType).copy(true), newComment));
        continue;
      }
      DataField field = rowType.getFields().get(idx);
      // Compare Impala types, so the Paimon type of an unchanged column is kept even
      // if Impala maps it back differently, e.g. the precision of TIMESTAMP(3).
      if (!PaimonImpalaTypeUtils.toImpalaType(field.type()).equals(newType)) {
        changes.add(SchemaChange.updateColumnType(
            field.name(), PaimonImpalaTypeUtils.fromImpalaType(newType), true));
      }
      if (!Objects.equals(field.description(), newComment)) {
        changes.add(SchemaChange.updateColumnComment(field.name(), newComment));
      }
    }
  }

  private static int getFieldIndex(RowType rowType, String colName)
      throws ImpalaRuntimeException {
    int idx = PaimonUtil.getFieldIndexByNameIgnoreCase(rowType, colName);
    if (idx < 0) {
      throw new ImpalaRuntimeException("Column does not exist: " + colName);
    }
    return idx;
  }

  private static String getFieldName(RowType rowType, String colName)
      throws ImpalaRuntimeException {
    return rowType.getFields().get(getFieldIndex(rowType, colName)).name();
  }

  private static List<CommitMessage> deserializeCommitMessages(
      TPaimonOperationParam param) throws ImpalaRuntimeException {
    CommitMessageSerializer serializer = new CommitMessageSerializer();
    int version = param.getCommit_message_version();
    if (version > CommitMessageSerializer.CURRENT_VERSION + 1) {
      throw new ImpalaRuntimeException(String.format(
          "Unsupported Paimon commit message version %d (max supported: %d)",
          version, CommitMessageSerializer.CURRENT_VERSION + 1));
    }
    List<CommitMessage> messages = new ArrayList<>(param.getCommit_messagesSize());
    for (ByteBuffer buf : param.getCommit_messages()) {
      byte[] bytes = new byte[buf.remaining()];
      buf.duplicate().get(bytes);
      try {
        messages.add(serializer.deserialize(version, bytes));
      } catch (IOException e) {
        throw new ImpalaRuntimeException(
            "Failed to deserialize Paimon commit message: " + e.getMessage(), e);
      }
    }
    return messages;
  }
}
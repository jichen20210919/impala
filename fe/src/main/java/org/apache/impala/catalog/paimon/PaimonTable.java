/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.impala.catalog.paimon;

import com.codahale.metrics.Timer;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.impala.catalog.CatalogException;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.Db;
import org.apache.impala.catalog.StructType;
import org.apache.impala.catalog.Table;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.catalog.VirtualColumn;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.common.PrintUtils;
import org.apache.impala.service.BackendConfig;
import org.apache.impala.thrift.TCatalogObjectType;
import org.apache.impala.thrift.TGetPartialCatalogObjectRequest;
import org.apache.impala.thrift.TGetPartialCatalogObjectResponse;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TPaimonCatalog;
import org.apache.impala.thrift.TPaimonContentFileStore;
import org.apache.impala.thrift.TPaimonTable;
import org.apache.impala.thrift.TPaimonTableKind;
import org.apache.impala.thrift.TTable;
import org.apache.impala.thrift.TTableDescriptor;
import org.apache.impala.thrift.TTableType;
import org.apache.impala.util.EventSequence;
import org.apache.impala.util.ListMap;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.types.DataField;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Representation of an Paimon table in the catalog cache.
 */
public class PaimonTable extends Table implements FePaimonTable {
  private static final Logger LOG = LoggerFactory.getLogger(PaimonTable.class);
  private static final Set<String> PAIMON_EXCLUDED_PROPERTIES = Sets.newHashSet();

  static {
      PAIMON_EXCLUDED_PROPERTIES.add(CoreOptions.PATH.key());
      PAIMON_EXCLUDED_PROPERTIES.add("owner");
  }

  // Paimon api table.
  private org.apache.paimon.table.Table table_;

  // Snapshot / schema ids of the currently loaded Paimon API table.
  private long catalogSnapshotId_ = -1;
  private long catalogSchemaId_ = -1;

  // Snapshot / schema ids from the last full schema, stats, and file-metadata load.
  // Used to skip reloading when reuseMetadata is true and neither id has changed.
  private long loadedSnapshotId_ = -1;
  private long loadedSchemaId_ = -1;

  // Cached data-file descriptors with block locations.
  private PaimonContentFileStore fileStore_;

  // Host index for block replicas in fileStore_. Replaced on each file-metadata load.
  private ListMap<TNetworkAddress> hostIndex_ = new ListMap<>();

  public PaimonTable(org.apache.hadoop.hive.metastore.api.Table msTable, Db db,
      String name, String owner) {
    super(msTable, db, name, owner);
  }

  @Override
  public List<Column> getColumns() {
    List<Column> cols = super.getColumns();
    if (!PaimonMorSystemColumns.isEnabled(this)) return cols;
    List<Column> withSys = Lists.newArrayList(cols);
    withSys.addAll(PaimonMorSystemColumns.create(cols.size()));
    return withSys;
  }

  @Override
  public Column getColumn(String name) {
    Column col = super.getColumn(name);
    if (col != null || !PaimonMorSystemColumns.isEnabled(this)) return col;
    for (PaimonColumn sys : PaimonMorSystemColumns.create(super.getColumns().size())) {
      if (sys.getName().equalsIgnoreCase(name)) return sys;
    }
    return null;
  }

  @Override
  public TTableDescriptor toThriftDescriptor(
      int tableId, Set<Long> referencedPartitions) {
    TTableDescriptor tableDescriptor =
        new TTableDescriptor(tableId, TTableType.PAIMON_TABLE, getTColumnDescriptors(),
            PaimonUtil.nativeHdfsClusteringCols(this, numClusteringCols_), name_,
            db_.getName());
    try {
      tableDescriptor.setPaimonTable(PaimonUtil.getTPaimonTable(this));
    } catch (IOException e) { throw new RuntimeException(e); }
    PaimonUtil.setSyntheticHdfsTableIfEnabled(this, tableDescriptor);
    return tableDescriptor;
  }

  @Override
  public TTable toThrift() {
    TTable tTable = super.toThrift();
    try {
      tTable.setPaimon_table(PaimonUtil.getTPaimonTable(this));
    } catch (IOException e) { throw new RuntimeException(e); }
    return tTable;
  }

  @Override
  protected void loadFromThrift(TTable thriftTable) throws TableLoadingException {
    super.loadFromThrift(thriftTable);
    TPaimonTable tpaimon = thriftTable.getPaimon_table();
    try {
      Preconditions.checkArgument(tpaimon.getKind() == TPaimonTableKind.JNI);
      table_ = PaimonUtil.deserialize(ByteBuffer.wrap(tpaimon.getJni_tbl_obj()));
      catalogSnapshotId_ = tpaimon.isSetCatalog_snapshot_id() ?
          tpaimon.getCatalog_snapshot_id() : PaimonUtil.getSnapshotId(table_);
      catalogSchemaId_ = tpaimon.isSetCatalog_schema_id() ?
          tpaimon.getCatalog_schema_id() : PaimonUtil.getSchemaId(table_);
      loadedSnapshotId_ = catalogSnapshotId_;
      loadedSchemaId_ = catalogSchemaId_;
      hostIndex_ = new ListMap<>();
      if (tpaimon.isSetContent_files()) {
        TPaimonContentFileStore content = tpaimon.getContent_files();
        List<TNetworkAddress> addrs = content.isSetNetwork_addresses() ?
            content.getNetwork_addresses() : null;
        fileStore_ = PaimonContentFileStore.fromThrift(content, addrs, hostIndex_);
      } else {
        fileStore_ = new PaimonContentFileStore();
      }
    } catch (Exception e) {
        throw new TableLoadingException("Failed to load paimon table from" +
                " thrift data.",e);
    }
  }

  @Override
  public TCatalogObjectType getCatalogObjectType() {
    return TCatalogObjectType.TABLE;
  }

  /**
   * Verify the table metadata.
   * @throws TableLoadingException when it is unsafe to load the table.
   */
  private void verifyTable(org.apache.hadoop.hive.metastore.api.Table msTbl)
      throws TableLoadingException {
      TPaimonCatalog catalog;
      try {
        catalog = PaimonUtil.getTPaimonCatalog(msTbl);
      } catch (IllegalArgumentException e) {
        throw new TableLoadingException(e.getMessage(), e);
      }
      if (catalog == TPaimonCatalog.HADOOP_CATALOG) {
          if (!msTbl.getParameters()
                  .containsKey(PaimonUtil.PAIMON_HADOOP_CATALOG_LOCATION)) {
            throw new TableLoadingException(
                    String.format(
                            "%s is required for paimon hadoop catalog table.",
                            PaimonUtil.PAIMON_HADOOP_CATALOG_LOCATION)
            );
          }
      }
      if (catalog == TPaimonCatalog.REST_CATALOG) {
        String uri = msTbl.getParameters().get(PaimonUtil.PAIMON_REST_URI);
        if (uri == null || uri.isEmpty()) {
          throw new TableLoadingException(String.format(
              "%s is required for paimon REST catalog table.",
              PaimonUtil.PAIMON_REST_URI));
        }
      }
  }

  /**
   * Load schema and partitioning schemes directly from Paimon.
   */
  public void loadSchemaFromPaimon()
      throws TableLoadingException, ImpalaRuntimeException {
    loadSchema();
    addVirtualColumns();
  }

  /**
   * Loads the HMS schema by Paimon schema
   */
  private void loadSchema() throws TableLoadingException {
    clearColumns();
    try {
      List<DataField> dataFields = getPaimonSchema().getFields();
      List<String> partitionKeys = getPaimonApiTable()
                                       .partitionKeys()
                                       .stream()
                                       .map(String::toLowerCase)
                                       .collect(Collectors.toList());
      List<FieldSchema> hiveFields = PaimonUtil.convertToHiveSchema(getPaimonSchema());
      List<Column> impalaFields = PaimonUtil.convertToImpalaSchema(getPaimonSchema());
      List<FieldSchema> hivePartitionedFields = Lists.newArrayList();
      List<FieldSchema> hiveNonPartitionedFields = Lists.newArrayList();
      List<Column> impalaNonPartitionedFields = Lists.newArrayList();
      List<Column> impalaPartitionedFields = Lists.newArrayList();
      // lookup the clustering columns
      for (String name : partitionKeys) {
        int colIndex = PaimonUtil.getFieldIndexByNameIgnoreCase(getPaimonSchema(), name);
        Preconditions.checkArgument(colIndex >= 0);
        hivePartitionedFields.add(hiveFields.get(colIndex));
        impalaPartitionedFields.add(impalaFields.get(colIndex));
      }
      // put non-clustering columns in natural order
      for (int i = 0; i < dataFields.size(); i++) {
        if (!partitionKeys.contains(dataFields.get(i).name().toLowerCase())) {
          hiveNonPartitionedFields.add(hiveFields.get(i));
          impalaNonPartitionedFields.add(impalaFields.get(i));
        }
      }
      // update hive ms table metadata
      if (!hivePartitionedFields.isEmpty()) {
        msTable_.setPartitionKeys(hivePartitionedFields);
      }
      msTable_.getSd().setCols(hiveNonPartitionedFields);
      // update impala table metadata
      int colPos = 0;
      for (Column col : impalaPartitionedFields) {
        col.setPosition(colPos++);
        addColumn(col);
      }
      for (Column col : impalaNonPartitionedFields) {
        col.setPosition(colPos++);
        addColumn(col);
      }
      numClusteringCols_ = impalaPartitionedFields.size();
      // sync table properties from underlying paimon table
      final Map<String, String> paimonProps =
          Maps.newHashMap(getPaimonApiTable().options());
      for (String key : PAIMON_EXCLUDED_PROPERTIES) { paimonProps.remove(key); }
      for (String key : paimonProps.keySet()) {
        msTable_.getParameters().put(key, paimonProps.get(key));
      }
    } catch (ImpalaRuntimeException e) {
      throw new TableLoadingException(e.getMessage(), e);
    }
  }

  /**
   * Add virtual columns for Paimon table: ROW__KIND, file/partition/bucket metadata
   * columns, and row_id / sequence_number for tables with row tracking enabled.
   */
  private void addVirtualColumns() {
    for (VirtualColumn vCol : PaimonUtil.getVirtualColumns(getPaimonApiTable())) {
      addVirtualColumn(vCol);
    }
  }

  @Override
  public void addColumn(Column col) {
    Preconditions.checkState(col instanceof PaimonColumn);
    PaimonColumn pCol = (PaimonColumn) col;
    colsByPos_.add(pCol);
    colsByName_.put(pCol.getName().toLowerCase(), col);
    ((StructType) type_.getItemType())
        .addField(new PaimonStructField(col.getName(), col.getType(), col.getComment(),
            pCol.getFieldId(), pCol.isNullable()));
  }

  /**
   * Loads the metadata of a Paimon table.
   * <p>
   * Schema and partitioning schemes are loaded directly from Paimon. for column stats,
   * will try to loaded from HMS first, if they are absent, will load from Paimon table.
   * The function also updates the table schema in HMS in order to
   * propagate alterations made to the Pqimon table to HMS.
   * </p>
   * <p>
   * When {@code reuseMetadata} is true and the Paimon snapshot id and schema id are
   * unchanged since the last full load, schema and stats reloading is skipped. The
   * Paimon API table handle is still refreshed so subsequent queries use a current
   * object. HMS-driven ALTER_TABLE events use this path for auto-refresh.
   * </p>
   */
  @Override
  public void load(boolean reuseMetadata, IMetaStoreClient msClient,
      org.apache.hadoop.hive.metastore.api.Table msTbl, String reason,
      EventSequence catalogTimeline) throws TableLoadingException {
    final Timer.Context context =
        getMetrics().getTimer(Table.LOAD_DURATION_METRIC).time();
    verifyTable(msTbl);
    try {
      // Copy the table to check later if anything has changed.
      msTable_ = msTbl;
      setTableStats(msTable_);
      // Load metadata from Paimon
      final Timer.Context ctxStorageLdTime =
          getMetrics().getTimer(Table.LOAD_DURATION_STORAGE_METADATA).time();
      try {
        table_ = PaimonUtil.createFileStoreTable(msTbl);
        catalogTimeline.markEvent("Loaded Paimon API table");
        catalogSnapshotId_ = PaimonUtil.getSnapshotId(table_);
        catalogSchemaId_ = PaimonUtil.getSchemaId(table_);
        if (reuseMetadata && canSkipDataReload()) {
          catalogTimeline.markEvent(
              "Paimon table reload skipped as no change detected");
        } else {
          loadSchemaFromPaimon();
          catalogTimeline.markEvent("Loaded schema from Paimon");
          applyPaimonTableStatsIfPresent();
          loadAllColumnStats(msClient, catalogTimeline);
          applyPaimonColumnStatsIfPresent();
          catalogTimeline.markEvent("Loaded stats from Paimon");
          loadFileMetadata(catalogTimeline);
          updateLoadedState();
        }
      } catch (Exception e) {
        throw new TableLoadingException(
            "Error loading metadata for Paimon table " + msTbl.getTableName(), e);
      } finally {
          catalogTimeline.markEvent("Loaded all from Paimon");
          storageMetadataLoadTime_ = ctxStorageLdTime.stop();
      }
      refreshLastUsedTime();
    } finally {
      context.stop();
    }
  }

  /**
   * Loads file descriptors and block locations for the current snapshot into
   * {@link #fileStore_}. Skipped when the API table is not a DataTable.
   */
  private void loadFileMetadata(EventSequence catalogTimeline)
      throws ImpalaRuntimeException {
    hostIndex_ = new ListMap<>();
    if (!(table_ instanceof DataTable)) {
      fileStore_ = new PaimonContentFileStore();
      catalogTimeline.markEvent("Skipped Paimon file metadata (not a DataTable)");
      return;
    }
    long startNs = System.nanoTime();
    PaimonFileMetadataLoader loader = new PaimonFileMetadataLoader(table_);
    fileStore_ = loader.loadTable(hostIndex_);
    catalogTimeline.markEvent("Loaded Paimon file descriptors");
    LOG.info("Loaded file and block metadata for {}. Time taken: {}",
        getFullName(), PrintUtils.printTimeNs(System.nanoTime() - startNs));
  }

  /**
   * Returns true when schema, stats, and file metadata can be skipped because the
   * Paimon snapshot and schema ids match the last fully loaded state and a content
   * file store is already present.
   */
  private boolean canSkipDataReload() {
    if (table_ == null || fileStore_ == null) return false;
    if (loadedSnapshotId_ == -1 && loadedSchemaId_ == -1) return false;
    return loadedSnapshotId_ == catalogSnapshotId_
        && loadedSchemaId_ == catalogSchemaId_;
  }

  /**
   * Makes the next load() reload schema, stats and file metadata even if the Paimon
   * snapshot and schema ids did not change, e.g. after the HMS stats were modified.
   */
  public void forceFullReloadOnNextLoad() {
    loadedSnapshotId_ = -1;
    loadedSchemaId_ = -1;
  }

  private void updateLoadedState() {
    loadedSnapshotId_ = catalogSnapshotId_;
    loadedSchemaId_ = catalogSchemaId_;
  }

  public long getCatalogSnapshotId() { return catalogSnapshotId_; }

  public long getCatalogSchemaId() { return catalogSchemaId_; }

  @Override
  public org.apache.paimon.table.Table getPaimonApiTable() {
    return table_;
  }

  @Override
  public PaimonContentFileStore getContentFileStore() {
    return fileStore_;
  }

  @Override
  public ListMap<TNetworkAddress> getHostIndex() {
    return hostIndex_;
  }

  @Override
  public TGetPartialCatalogObjectResponse getPartialInfo(
      TGetPartialCatalogObjectRequest req) throws CatalogException {
    Preconditions.checkState(isLoaded(), "unloaded table: %s", getFullName());
    TGetPartialCatalogObjectResponse resp = super.getPartialInfo(req);
    Preconditions.checkState(resp.table_info != null);
    if (req.table_info_selector.want_paimon_table) {
      try {
        resp.table_info.setPaimon_table(
            PaimonUtil.getTPaimonTable(this, /* includeContentFiles */ false));
      } catch (IOException e) {
        throw new CatalogException("Failed to serialize Paimon table", e);
      }
      resp.table_info.paimon_table.setCatalog_snapshot_id(catalogSnapshotId_);
      resp.table_info.paimon_table.setCatalog_schema_id(catalogSchemaId_);
    }
    if (req.table_info_selector.want_paimon_table
        && req.table_info_selector.want_partition_files) {
      boolean paginationRequested = req.table_info_selector.isSetPaimon_file_offset();
      long fileOffset = paginationRequested ?
          req.table_info_selector.paimon_file_offset : 0;
      long fileLimit = paginationRequested ?
          BackendConfig.INSTANCE.getCatalogPartialFetchMaxFiles() : Long.MAX_VALUE;
      PaimonContentFileStore store =
          fileStore_ == null ? new PaimonContentFileStore() : fileStore_;
      long totalFiles = store.getNumFiles();
      TPaimonContentFileStore partial = store.toThriftPartial(fileOffset, fileLimit);
      long filesReturned = PaimonContentFileStore.countContentFiles(partial);
      resp.table_info.paimon_table.setContent_files(partial);
      if (fileOffset == 0) partial.setTotal_file_count(totalFiles);
      if (filesReturned < totalFiles) {
        LOG.warn("Returning {}/{} files for Paimon table {} (offset {}). " +
                "Coordinator will fetch remaining files in follow-up requests.",
            filesReturned, totalFiles, getFullName(), fileOffset);
      }
      if (!resp.table_info.isSetNetwork_addresses()) {
        resp.table_info.setNetwork_addresses(hostIndex_.getList());
      }
    }
    return resp;
  }

  @Override
  public String toString() {
    return String.format("Paimon Table: %s", getFullName());
  }
}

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

import static org.apache.impala.catalog.Table.isExternalPurgeTable;
import static org.apache.paimon.CoreOptions.PARTITION_DEFAULT_NAME;
import static org.apache.paimon.CoreOptions.PARTITION_GENERATE_LEGACY_NAME;
import static org.apache.paimon.utils.HadoopUtils.HADOOP_LOAD_DEFAULT_CONFIG;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.flatbuffers.FlatBufferBuilder;

import org.apache.commons.lang3.SerializationUtils;
import org.apache.hadoop.hive.common.StatsSetupConst;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.TableType;
import org.apache.hadoop.hive.metastore.api.BinaryColumnStatsData;
import org.apache.hadoop.hive.metastore.api.BooleanColumnStatsData;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsData;
import org.apache.hadoop.hive.metastore.api.DoubleColumnStatsData;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.LongColumnStatsData;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.StringColumnStatsData;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.DatabaseNotFoundException;
import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.MetaStoreClientPool;
import org.apache.impala.catalog.StructField;
import org.apache.impala.catalog.StructType;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.VirtualColumn;
import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.common.PrintUtils;
import org.apache.impala.compat.MetastoreShim;
import org.apache.impala.fb.FbPaimonDataFileFormat;
import org.apache.impala.fb.FbPaimonDeletionVector;
import org.apache.impala.fb.FbPaimonMergeFile;
import org.apache.impala.fb.FbPaimonMergeSplit;
import org.apache.impala.fb.FbPaimonPartitionValue;
import org.apache.impala.fb.FbPaimonSplitMetadata;
import org.apache.impala.fb.FbSplitFileMetadata;
import org.apache.impala.thrift.TColumn;
import org.apache.impala.thrift.TCreateTableParams;
import org.apache.impala.thrift.THdfsFileFormat;
import org.apache.impala.thrift.THdfsPartition;
import org.apache.impala.thrift.THdfsPartitionLocation;
import org.apache.impala.thrift.THdfsStorageDescriptor;
import org.apache.impala.thrift.THdfsTable;
import org.apache.impala.thrift.TDescribeHistoryParams;
import org.apache.impala.thrift.TGetTableHistoryResult;
import org.apache.impala.thrift.TGetTableHistoryResultItem;
import org.apache.impala.thrift.TPaimonCatalog;
import org.apache.impala.thrift.TPaimonTable;
import org.apache.impala.thrift.TPaimonTableKind;
import org.apache.impala.thrift.TResultSet;
import org.apache.impala.thrift.TResultSetMetadata;
import org.apache.impala.thrift.TShowFilesParams;
import org.apache.impala.thrift.TTableStats;
import org.apache.impala.thrift.TVirtualColumnType;
import org.apache.impala.util.MetaStoreUtil;
import org.apache.impala.util.TResultRowBuilder;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.AbstractCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.hive.HiveCatalog;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.hive.LocationKeyExtractor;
import org.apache.paimon.hive.utils.HiveUtils;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.ColStats;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.utils.InternalRowPartitionComputer;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.commons.lang3.StringUtils;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * Utils for common paimon related functions.
 */
public class PaimonUtil {
  final static Logger LOG = LoggerFactory.getLogger(PaimonUtil.class);

  public static final String PAIMON_STORAGE_HANDLER =
      "org.apache.paimon.hive.PaimonStorageHandler";
  public static final String STORAGE_HANDLER = "storage_handler";
  public static final String PAIMON_CATALOG = "paimon.catalog";
  public static final String HIVE_CATALOG = "hive";
  public static final String REST_CATALOG = "rest";
  public static final String PAIMON_PROPERTY_PREFIX = "";
  public static final String PAIMON_HADOOP_CATALOG_LOCATION = "paimon.catalog_location";
  public static final String PAIMON_TABLE_LOCATION = "paimon_location";
  public static final String PAIMON_TABLE_IDENTIFIER = "paimon.table_identifier";
  /** REST catalog endpoint URI (required when paimon.catalog=rest). */
  public static final String PAIMON_REST_URI = "paimon.rest.uri";
  /** Optional warehouse for REST catalog. */
  public static final String PAIMON_REST_WAREHOUSE = "paimon.rest.warehouse";
  public static final String TBL_PROP_COMMENT = "comment";

  // Table properties that cannot be changed by ALTER TABLE SET/UNSET TBLPROPERTIES:
  // they locate the table or define its partitioning and primary key.
  public static final Set<String> ALTER_PROTECTED_PROPERTIES = ImmutableSet.of(
      CoreOptions.PATH.key(), PAIMON_CATALOG, PAIMON_HADOOP_CATALOG_LOCATION,
      PAIMON_TABLE_IDENTIFIER, PAIMON_TABLE_LOCATION, STORAGE_HANDLER,
      CoreOptions.PRIMARY_KEY.key(), CoreOptions.PARTITION.key());

  // Table properties that belong to HMS rather than to the Paimon table options.
  private static final Set<String> HMS_ONLY_PROPERTIES = ImmutableSet.of(
      org.apache.impala.catalog.Table.TBL_PROP_EXTERNAL_TABLE,
      org.apache.impala.catalog.Table.TBL_PROP_EXTERNAL_TABLE_PURGE,
      org.apache.impala.catalog.Table.TBL_PROP_LAST_DDL_TIME,
      StatsSetupConst.ROW_COUNT, StatsSetupConst.TOTAL_SIZE,
      StatsSetupConst.RAW_DATA_SIZE, StatsSetupConst.NUM_FILES,
      StatsSetupConst.COLUMN_STATS_ACCURATE);
  private static final String IMPALA_PROPERTY_PREFIX = "impala.";

  /**
   * Returns true if the table property 'key' is stored only in HMS and is not a Paimon
   * table option. The table comment is stored in both places and is not included.
   */
  public static boolean isHmsOnlyProperty(String key) {
    return HMS_ONLY_PROPERTIES.contains(key) || key.startsWith(IMPALA_PROPERTY_PREFIX);
  }

  private static final HiveConf hiveConf_ = new HiveConf();
  public static Catalog catalog_ = null;
  private static final String metastoreClientClass_ =
      "org.apache.hadoop.hive.metastore.HiveMetaStoreClient";

  /**
   * Returns true if the given Metastore Table represents an Paimon table.
   * Versions of Hive/Paimon are inconsistent which Paimon related fields are set
   * (e.g., HIVE-6548 changed the input format to null).
   * For maximum compatibility consider all known fields that indicate an Paimon table.
   */
  public static boolean isPaimonTable(org.apache.hadoop.hive.metastore.api.Table msTbl) {
    if (msTbl.getParameters() != null
        && PAIMON_STORAGE_HANDLER.equals(
            msTbl.getParameters().getOrDefault(STORAGE_HANDLER, ""))) {
      return true;
    }
    StorageDescriptor sd = msTbl.getSd();
    if (sd == null) return false;
    if (sd.getInputFormat() != null
        && sd.getInputFormat().equals(HdfsFileFormat.PAIMON.inputFormat())) {
      return true;
    } else
      return sd.getSerdeInfo() != null && sd.getSerdeInfo().getSerializationLib() != null
          && sd.getSerdeInfo().getSerializationLib().equals(
              HdfsFileFormat.PAIMON.serializationLib());
  }

  public static ByteBuffer serialize(FePaimonTable paimonTable) throws IOException {
    return ByteBuffer.wrap(SerializationUtils.serialize(paimonTable.getPaimonApiTable()));
  }

  public static Table deserialize(ByteBuffer b) throws Exception {
    return SerializationUtils.deserialize(b.array());
  }

  /**
   * Latest Paimon snapshot id for the API table, or -1 when there is no snapshot.
   */
  public static long getSnapshotId(Table table) {
    if (table == null) return -1L;
    return table.latestSnapshot().map(Snapshot::id).orElse(-1L);
  }

  /**
   * Paimon schema id for a FileStoreTable, or -1 when unavailable.
   */
  public static long getSchemaId(Table table) {
    if (!(table instanceof FileStoreTable)) return -1L;
    return ((FileStoreTable) table).schema().id();
  }

  /**
   * Get Thrift object for paimon table.
   */
  public static TPaimonTable getTPaimonTable(FePaimonTable paimonTable)
      throws IOException {
    return getTPaimonTable(paimonTable, /* includeContentFiles */ true);
  }

  /**
   * Builds thrift for a Paimon table. When {@code includeContentFiles} is false,
   * omits the content-file store (partial descriptor-only responses).
   */
  public static TPaimonTable getTPaimonTable(FePaimonTable paimonTable,
      boolean includeContentFiles) throws IOException {
    TPaimonTable t_ = new TPaimonTable();
    t_.setKind(TPaimonTableKind.JNI);
    t_.setJni_tbl_obj(serialize(paimonTable));
    Table table = paimonTable.getPaimonApiTable();
    if (table instanceof DataTable) {
      t_.setTable_location(((DataTable) table).location().toString());
    }
    t_.setCatalog_snapshot_id(getSnapshotId(table));
    t_.setCatalog_schema_id(getSchemaId(table));
    if (includeContentFiles && paimonTable.getContentFileStore() != null) {
      t_.setContent_files(paimonTable.getContentFileStore().toThrift(
          paimonTable.getHostIndex().getList()));
    }
    return t_;
  }

  /**
   * Converts Paimon schema to a Hive schema.
   */
  public static List<FieldSchema> convertToHiveSchema(RowType schema)
      throws ImpalaRuntimeException {
    List<FieldSchema> ret = new ArrayList<>();
    for (DataField dataField : schema.getFields()) {
      ret.add(new FieldSchema(dataField.name().toLowerCase(),
          PaimonHiveTypeUtils.toTypeInfo(dataField.type()).getTypeName(),
          dataField.description()));
    }
    return ret;
  }

  /**
   * function to close autoClosable object quitely.
   */
  public static void closeQuitely(AutoCloseable closeable) {
    if (closeable != null) {
      try {
        closeable.close();
      } catch (Exception e) { LOG.warn("Error closing " + closeable, e); }
    }
  }

  /**
   * Converts Paimon schema to an Impala schema.
   */
  public static List<Column> convertToImpalaSchema(RowType schema)
      throws ImpalaRuntimeException {
    List<Column> ret = new ArrayList<>();
    int pos = 0;
    for (DataField dataField : schema.getFields()) {
      Type colType = PaimonImpalaTypeUtils.toImpalaType(dataField.type());
      String unsupported =
          colType.isInvalid() ? dataField.type().asSQLString() : null;
      ret.add(new PaimonColumn(dataField.name().toLowerCase(), colType,
          dataField.description(), pos++, dataField.id(), dataField.type().isNullable(),
          unsupported));
    }
    return ret;
  }

  /**
   * Generates Paimon schema from given columns.
   */
  public static Schema genPaimonSchema(List<TColumn> columns, List<String> partitionKeys,
      Map<String, String> options, @Nullable String comment) {
    Schema.Builder schemaBuilder = Schema.newBuilder();
    for (TColumn column : columns) {
      schemaBuilder.column(column.getColumnName().toLowerCase(),
          PaimonImpalaTypeUtils.fromImpalaType(Type.fromThrift(column.getColumnType())),
          column.isSetComment() ? column.getComment() : null);
    }
    if (!partitionKeys.isEmpty()) { schemaBuilder.partitionKeys(partitionKeys); }
    if (!options.isEmpty()) { schemaBuilder.options(options); }
    if (comment != null) { schemaBuilder.comment(comment); }
    return schemaBuilder.build();
  }

  /**
   * Builds an in-memory {@link FileStoreTable} for CTAS analysis. The schema and options
   * match what catalogd creates via {@link PaimonCatalogOpExecutor#createTable}.
   */
  public static FileStoreTable createInMemoryFileStoreTable(
      org.apache.hadoop.hive.metastore.api.Table msTable, TCreateTableParams params)
      throws ImpalaRuntimeException {
    try {
      List<TColumn> allColumns = Lists.newArrayList(params.getColumns());
      List<String> partitionKeys = Lists.newArrayList();
      List<String> primaryKeys = Lists.newArrayList();
      Map<String, String> tableProps = new HashMap<>(params.getTable_properties());

      if (params.getPartition_columnsSize() > 0) {
        Preconditions.checkArgument(
            !tableProps.containsKey(CoreOptions.PARTITION.key()));
        allColumns.addAll(params.getPartition_columns());
        partitionKeys.addAll(params.getPartition_columns()
            .stream()
            .map(c -> c.getColumnName().toLowerCase())
            .collect(Collectors.toList()));
        tableProps.remove(CoreOptions.PARTITION.key());
      }
      if (tableProps.containsKey(CoreOptions.PARTITION.key())) {
        Preconditions.checkArgument(params.getPartition_columnsSize() <= 0);
        partitionKeys.clear();
        partitionKeys.addAll(Arrays.stream(
            tableProps.get(CoreOptions.PARTITION.key()).split(","))
            .collect(Collectors.toList()));
        tableProps.remove(CoreOptions.PARTITION.key());
      }

      if (params.getPrimary_key_column_namesSize() > 0) {
        primaryKeys.addAll(params.getPrimary_key_column_names());
        Preconditions.checkArgument(
            !tableProps.containsKey(CoreOptions.PRIMARY_KEY.key()));
      }
      if (tableProps.containsKey(CoreOptions.PRIMARY_KEY.key())) {
        primaryKeys.clear();
        primaryKeys.addAll(Arrays.stream(
            tableProps.get(CoreOptions.PRIMARY_KEY.key()).split(","))
            .collect(Collectors.toList()));
      }
      tableProps.put(CoreOptions.PRIMARY_KEY.key(), StringUtils.join(primaryKeys, ","));

      String location = msTable.getSd().getLocation();
      Path path = new Path(location);
      CatalogContext context = catalogContext(msTable, location);
      FileIO fileIO = FileIO.get(path, context);
      Schema schema = genPaimonSchema(allColumns, partitionKeys, tableProps,
          params.getComment());
      TableSchema tableSchema = TableSchema.create(0, schema);
      return FileStoreTableFactory.create(fileIO, path, tableSchema);
    } catch (Exception e) {
      throw new ImpalaRuntimeException(
          "Failed to create in-memory Paimon table for CTAS", e);
    }
  }

  /**
   * Returns the corresponding paimon catalog implementation.
   */
  public static Catalog getPaimonCatalog(TPaimonCatalog catalog, boolean isExternal,
      String warehouse_location) throws ImpalaRuntimeException {
    return getPaimonCatalog(catalog, isExternal, warehouse_location, null);
  }

  /**
   * Returns the corresponding paimon catalog implementation. For
   * {@link TPaimonCatalog#REST_CATALOG}, {@code props} must contain
   * {@link #PAIMON_REST_URI} (and may contain {@link #PAIMON_REST_WAREHOUSE} and other
   * {@code paimon.rest.*} options forwarded to the REST client).
   */
  public static Catalog getPaimonCatalog(TPaimonCatalog catalog, boolean isExternal,
      String warehouse_location, Map<String, String> props)
      throws ImpalaRuntimeException {
    switch (catalog) {
      case HADOOP_CATALOG: {
        Preconditions.checkNotNull(
            warehouse_location, "warehouse location should not be null");
        CatalogContext context = CatalogContext.create(new Path(warehouse_location));
        return CatalogFactory.createCatalog(context);
      }
      case HIVE_CATALOG: {
        try {
          String location = "";
          if (MetastoreShim.getMajorVersion() == 2) {
            location = hiveConf_.get(HiveConf.ConfVars.METASTOREWAREHOUSE.varname);
          } else {
            location = isExternal ?
                hiveConf_.get(MetastoreShim.HIVE_METASTORE_WAREHOUSE_EXTERNAL) :
                hiveConf_.get(HiveConf.ConfVars.METASTOREWAREHOUSE.varname);
          }
          Path path = new Path(location);
          Options catalogOptions = new Options();
          catalogOptions.set(CatalogOptions.WAREHOUSE, location);
          CatalogContext catalogContext = CatalogContext.create(catalogOptions);
          FileIO fileIO = FileIO.get(path, catalogContext);
          HiveCatalog externalWarehouseCatalog =
              new HiveCatalog(fileIO, hiveConf_, metastoreClientClass_, location);
          return externalWarehouseCatalog;
        } catch (Exception ex) {
          throw new ImpalaRuntimeException("failed to create hive catalog : ", ex);
        }
      }
      case REST_CATALOG: {
        try {
          return createRestCatalog(props);
        } catch (ImpalaRuntimeException e) {
          throw e;
        } catch (Exception ex) {
          throw new ImpalaRuntimeException("failed to create REST catalog: ", ex);
        }
      }
      default: throw new ImpalaRuntimeException("Unexpected catalog type: " + catalog);
    }
  }

  /**
   * Opens a Paimon {@code RESTCatalog} from Impala table properties.
   */
  public static Catalog createRestCatalog(Map<String, String> props)
      throws ImpalaRuntimeException {
    if (props == null || !props.containsKey(PAIMON_REST_URI)
        || props.get(PAIMON_REST_URI) == null
        || props.get(PAIMON_REST_URI).isEmpty()) {
      throw new ImpalaRuntimeException(
          PAIMON_REST_URI + " is required when paimon.catalog=rest");
    }
    Options catalogOptions = new Options();
    catalogOptions.set(CatalogOptions.METASTORE, REST_CATALOG);
    catalogOptions.set(CatalogOptions.URI, props.get(PAIMON_REST_URI));
    String warehouse = props.get(PAIMON_REST_WAREHOUSE);
    if (warehouse != null && !warehouse.isEmpty()) {
      catalogOptions.set(CatalogOptions.WAREHOUSE, warehouse);
    }
    // Forward remaining paimon.rest.* keys (strip prefix) for tokens / auth.
    final String restPrefix = "paimon.rest.";
    for (Map.Entry<String, String> e : props.entrySet()) {
      String key = e.getKey();
      if (key == null || !key.startsWith(restPrefix)) continue;
      String restKey = key.substring(restPrefix.length());
      if ("uri".equals(restKey) || "warehouse".equals(restKey)) continue;
      if (e.getValue() != null) catalogOptions.set(restKey, e.getValue());
    }
    CatalogContext context = CatalogContext.create(catalogOptions);
    return CatalogFactory.createCatalog(context);
  }

  /**
   * get Paimon Identifier object.
   */
  public static Identifier getTableIdentifier(String dbName, String tableName) {
    return new Identifier(dbName, tableName);
  }

  /**
   * Generates Paimon table identifier from HMS table object.
   */
  public static Identifier getTableIdentifier(
      org.apache.hadoop.hive.metastore.api.Table msTable) {
    String name = msTable.getParameters().get(PAIMON_TABLE_IDENTIFIER);
    if (name == null || name.isEmpty()) {
      return getTableIdentifier(
          msTable.getDbName().toLowerCase(), msTable.getTableName().toLowerCase());
    } else {
      if (!name.contains(".")) {
        return getTableIdentifier(msTable.getDbName(), name);
      } else {
        String[] names = name.split("\\.");
        return getTableIdentifier(names[0], names[1]);
      }
    }
  }

  /**
   * Convert paimon column stats to HMS ColumnStatisticsData. Stats that are not set in
   * the Paimon statistics are -1, i.e. unknown, as the HMS defaults would be 0.
   */
  public static Optional<ColumnStatisticsData> convertColStats(
      ColStats<?> colStats, DataField dataField) {
    ColumnStatisticsData columnStatisticsData = new ColumnStatisticsData();
    colStats.deserializeFieldsFromString(dataField.type());

    Set<DataTypeFamily> fieldFamilySet = dataField.type().getTypeRoot().getFamilies();
    if (fieldFamilySet.contains(DataTypeFamily.NUMERIC)) {
      if (fieldFamilySet.contains(DataTypeFamily.INTEGER_NUMERIC)) {
        // LONG_STATS
        LongColumnStatsData longColumnStatsData = new LongColumnStatsData();
        if (colStats.nullCount().isPresent()) {
          longColumnStatsData.setNumNulls(colStats.nullCount().getAsLong());
        } else {
          longColumnStatsData.setNumNulls(-1);
        }
        if (dataField.type() instanceof BigIntType) {
          if (colStats.min().isPresent()) {
            longColumnStatsData.setLowValue((Long) colStats.min().get());
          }
          if (colStats.max().isPresent()) {
            longColumnStatsData.setHighValue((Long) colStats.max().get());
          }
        } else if (dataField.type() instanceof IntType) {
          if (colStats.min().isPresent()) {
            longColumnStatsData.setLowValue((Integer) colStats.min().get());
          }
          if (colStats.max().isPresent()) {
            longColumnStatsData.setHighValue((Integer) colStats.max().get());
          }
        } else if (dataField.type() instanceof SmallIntType) {
          if (colStats.min().isPresent()) {
            longColumnStatsData.setLowValue((Short) colStats.min().get());
          }
          if (colStats.max().isPresent()) {
            longColumnStatsData.setHighValue((Short) colStats.max().get());
          }
        } else if (dataField.type() instanceof TinyIntType) {
          if (colStats.min().isPresent()) {
            longColumnStatsData.setLowValue((Byte) colStats.min().get());
          }
          if (colStats.max().isPresent()) {
            longColumnStatsData.setHighValue((Byte) colStats.max().get());
          }
        } else {
          LOG.warn(String.format("Column stats doesn't support data type %s",
                  dataField.type().asSQLString()));
          return Optional.empty();
        }

        if (colStats.distinctCount().isPresent()) {
          longColumnStatsData.setNumDVs(colStats.distinctCount().getAsLong());
        } else {
          longColumnStatsData.setNumDVs(-1);
        }
        columnStatisticsData.setLongStats(longColumnStatsData);
        return Optional.of(columnStatisticsData);
      } else if (fieldFamilySet.contains(DataTypeFamily.APPROXIMATE_NUMERIC)) {
        // DOUBLE_STATS
        DoubleColumnStatsData doubleColumnStatsData = new DoubleColumnStatsData();
        if (colStats.nullCount().isPresent()) {
          doubleColumnStatsData.setNumNulls(colStats.nullCount().getAsLong());
        } else {
          doubleColumnStatsData.setNumNulls(-1);
        }
        if (dataField.type() instanceof DoubleType) {
          if (colStats.min().isPresent()) {
            doubleColumnStatsData.setLowValue((Double) colStats.min().get());
          }
          if (colStats.max().isPresent()) {
            doubleColumnStatsData.setHighValue((Double) colStats.max().get());
          }
        } else if (dataField.type() instanceof FloatType) {
          if (colStats.min().isPresent()) {
            doubleColumnStatsData.setLowValue((Float) colStats.min().get());
          }
          if (colStats.max().isPresent()) {
            doubleColumnStatsData.setHighValue((Float) colStats.max().get());
          }
        } else {
            LOG.warn(String.format("Column stats doesn't support data type %s",
                    dataField.type().asSQLString()));
            return Optional.empty();
        }
        if (colStats.distinctCount().isPresent()) {
          doubleColumnStatsData.setNumDVs(colStats.distinctCount().getAsLong());
        } else {
          doubleColumnStatsData.setNumDVs(-1);
        }
        columnStatisticsData.setDoubleStats(doubleColumnStatsData);
        return Optional.of(columnStatisticsData);

      } else {
          LOG.warn(String.format("Column stats doesn't support data type %s",
                  dataField.type().asSQLString()));
          return Optional.empty();
      }
    } else if (fieldFamilySet.contains(DataTypeFamily.CHARACTER_STRING)) {
      // STRING_STATS
      StringColumnStatsData stringColumnStatsData = new StringColumnStatsData();
      if (colStats.nullCount().isPresent()) {
        stringColumnStatsData.setNumNulls(colStats.nullCount().getAsLong());
      } else {
        stringColumnStatsData.setNumNulls(-1);
      }
      if (colStats.avgLen().isPresent()) {
        stringColumnStatsData.setAvgColLen(colStats.avgLen().getAsLong());
      } else {
        stringColumnStatsData.setAvgColLen(-1);
      }
      if (colStats.maxLen().isPresent()) {
        stringColumnStatsData.setMaxColLen(colStats.maxLen().getAsLong());
      } else {
        stringColumnStatsData.setMaxColLen(-1);
      }
      if (colStats.distinctCount().isPresent()) {
        stringColumnStatsData.setNumDVs(colStats.distinctCount().getAsLong());
      } else {
        stringColumnStatsData.setNumDVs(-1);
      }
      columnStatisticsData.setStringStats(stringColumnStatsData);
      return Optional.of(columnStatisticsData);

    } else if (fieldFamilySet.contains(DataTypeFamily.BINARY_STRING)) {
      // BINARY_STATS
      BinaryColumnStatsData binaryColumnStatsData = new BinaryColumnStatsData();
      if (colStats.nullCount().isPresent()) {
        binaryColumnStatsData.setNumNulls(colStats.nullCount().getAsLong());
      } else {
        binaryColumnStatsData.setNumNulls(-1);
      }
      if (colStats.avgLen().isPresent()) {
        binaryColumnStatsData.setAvgColLen(colStats.avgLen().getAsLong());
      } else {
        binaryColumnStatsData.setAvgColLen(-1);
      }
      if (colStats.maxLen().isPresent()) {
        binaryColumnStatsData.setMaxColLen(colStats.maxLen().getAsLong());
      } else {
        binaryColumnStatsData.setMaxColLen(-1);
      }
      columnStatisticsData.setBinaryStats(binaryColumnStatsData);
      return Optional.of(columnStatisticsData);

    } else if (dataField.type() instanceof BooleanType) {
      // BOOLEAN_STATS
      BooleanColumnStatsData booleanColumnStatsData = new BooleanColumnStatsData();
      if (colStats.nullCount().isPresent()) {
        booleanColumnStatsData.setNumNulls(colStats.nullCount().getAsLong());
      } else {
        booleanColumnStatsData.setNumNulls(-1);
      }
      // Paimon has no number of true and false values.
      booleanColumnStatsData.setNumTrues(-1);
      booleanColumnStatsData.setNumFalses(-1);
      columnStatisticsData.setBooleanStats(booleanColumnStatsData);
      return Optional.of(columnStatisticsData);

    } else {
        LOG.warn(String.format("Column stats doesn't support data type %s",
                dataField.type().asSQLString()));
        return Optional.empty();
    }
  }

  /**
   * Get FileStore Object for paimon table in HMS.
   */
  public static FileStoreTable createFileStoreTable(
      org.apache.hadoop.hive.metastore.api.Table table) throws MetaException {
    Options options = HiveUtils.extractCatalogConfig(FePaimonTable.jobConf);
    options.set(CoreOptions.PATH,
        LocationKeyExtractor.getPaimonLocation(FePaimonTable.jobConf, table));
    CatalogContext catalogContext;
    if (options.get(HADOOP_LOAD_DEFAULT_CONFIG)) {
      catalogContext = CatalogContext.create(options, FePaimonTable.jobConf);
    } else {
      catalogContext = CatalogContext.create(options);
    }
    return FileStoreTableFactory.create(catalogContext);
  }

  /**
   * Get FileStore Object for specified location
   */
  public static FileStoreTable createFileStoreTable(String tableLocation)
      throws MetaException {
    Options options = HiveUtils.extractCatalogConfig(FePaimonTable.jobConf);
    options.set(CoreOptions.PATH, tableLocation);
    CatalogContext catalogContext;
    if (options.get(HADOOP_LOAD_DEFAULT_CONFIG)) {
      catalogContext = CatalogContext.create(options, FePaimonTable.jobConf);
    } else {
      catalogContext = CatalogContext.create(options);
    }
    return FileStoreTableFactory.create(catalogContext);
  }

  /**
   * Return paimon catalog from table properties
   */
  public static List<String> fieldNames(RowType rowType) {
    return rowType.getFields()
        .stream()
        .map(DataField::name)
        .map(String::toLowerCase)
        .collect(Collectors.toList());
  }

  /**
   * check  if the given table has primary keys
   */
  public static boolean hasPrimaryKey(Table table) {
    return !table.primaryKeys().isEmpty();
  }

  /**
   * check  if the given table is partitioned
   */
  public static boolean hasPartition(Table table) {
    return !table.partitionKeys().isEmpty();
  }

  /**
   * True when the table uses a fixed positive bucket count ({@code bucket > 0}).
   */
  public static boolean isFixedBucket(Table table) {
    return CoreOptions.fromMap(table.options()).bucket() > 0;
  }

  /**
   * Ordered bucket-key column names, or empty when not fixed-bucket / unavailable.
   */
  public static List<String> getBucketKeyNames(Table table) {
    if (!isFixedBucket(table)) return java.util.Collections.emptyList();
    if (table instanceof FileStoreTable) {
      List<String> keys = ((FileStoreTable) table).schema().bucketKeys();
      if (keys != null && !keys.isEmpty()) return keys;
    }
    String raw = table.options().get(CoreOptions.BUCKET_KEY.key());
    if (raw == null || raw.isEmpty()) {
      // Default: primary keys, else empty (full-row buckets are not RF-prunable).
      return table.primaryKeys() == null ? java.util.Collections.emptyList() :
          table.primaryKeys();
    }
    return Lists.newArrayList(raw.split(","));
  }

  /**
   * Field indexes in {@code table.rowType()} for the bucket-key columns, in order.
   */
  public static List<Integer> getBucketKeyFieldIndexes(Table table) {
    List<String> keys = getBucketKeyNames(table);
    if (keys.isEmpty()) return java.util.Collections.emptyList();
    List<Integer> indexes = Lists.newArrayListWithCapacity(keys.size());
    for (String key : keys) {
      int idx = getFieldIndexByNameIgnoreCase(table.rowType(), key.trim());
      if (idx < 0) return java.util.Collections.emptyList();
      indexes.add(idx);
    }
    return indexes;
  }

  /**
   * Returns true if the table has 'row-tracking.enabled', i.e. every row has the
   * _ROW_ID and _SEQUENCE_NUMBER system fields.
   */
  public static boolean isRowTrackingEnabled(Table table) {
    return CoreOptions.fromMap(table.options()).rowTrackingEnabled();
  }

  /**
   * Returns the virtual columns of the given Paimon table. ROW__KIND and the Impala
   * file/partition/bucket metadata columns are always available; row_id and
   * sequence_number only when row tracking is enabled. File metadata columns are
   * filled on the JNI scanner path.
   */
  public static List<VirtualColumn> getVirtualColumns(Table table) {
    List<VirtualColumn> virtualColumns = Lists.newArrayList(
        VirtualColumn.ROW_KIND,
        VirtualColumn.INPUT_FILE_NAME,
        VirtualColumn.FILE_POSITION,
        VirtualColumn.PARTITION_VALUE_SERIALIZED,
        VirtualColumn.BUCKET_ID);
    if (isRowTrackingEnabled(table)) {
      for (VirtualColumn vCol : Arrays.asList(
          VirtualColumn.PAIMON_ROW_ID, VirtualColumn.PAIMON_SEQUENCE_NUMBER)) {
        if (getFieldIndexByNameIgnoreCase(table.rowType(), vCol.getName()) >= 0) {
          LOG.warn("Column '{}' of table {} hides the {} virtual column.",
              vCol.getName(), table.fullName(), vCol.getName());
        }
        virtualColumns.add(vCol);
      }
    }
    return virtualColumns;
  }

  /**
   * Returns the Paimon system field id read for the given row tracking virtual column.
   */
  public static int getRowTrackingFieldId(TVirtualColumnType type) {
    switch (type) {
      case PAIMON_ROW_ID: return SpecialFields.ROW_ID.id();
      case PAIMON_SEQUENCE_NUMBER: return SpecialFields.SEQUENCE_NUMBER.id();
      default:
        throw new IllegalArgumentException("Not a row tracking virtual column: " + type);
    }
  }

  /**
   * lookup result for given table, max 1000 rows.
   */
  public static List<InternalRow> lookupInTable(Table table, List<Predicate> predicates) {
    return lookupInTable(table, predicates, 1000);
  }

  /**
   * lookup result for given table.
   */
  protected static List<InternalRow> lookupInTable(
      Table table, List<Predicate> predicates, int maxcount) {
    ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicates);
    List<Split> splits = readBuilder.newScan().plan().splits();
    TableRead read = readBuilder.newRead();
    final List<InternalRow> internalRows = Lists.newArrayList();
    try {
      try (RecordReader<InternalRow> recordReader = read.createReader(splits)) {
        RecordReader.RecordIterator<InternalRow> recordIterator =
            recordReader.readBatch();
        InternalRow internalRow = null;
        while ((internalRow = recordIterator.next()) != null) {
          internalRows.add(internalRow);
          if (internalRows.size() >= maxcount) { break; }
        }
      }
    } catch (IOException ex) {
      LOG.warn("failed to read table", ex);
      return Lists.newArrayList();
    }
    return internalRows;
  }

  /**
   * check whether the given table support predicate pushdown.
   */
  public static boolean canApplyPredicatePushDown(Table table) {
    return table instanceof FileStoreTable;
  }

  /**
   * query the snapshot history for paimon table.
   */
  public static TGetTableHistoryResult getPaimonTableHistory(FePaimonTable feTable,
      TDescribeHistoryParams params) throws DatabaseNotFoundException {
    try {
      TGetTableHistoryResult historyResult = new TGetTableHistoryResult();
      FileStoreTable table = (FileStoreTable) feTable.getPaimonApiTable();
      SnapshotManager snapshotManager = table.snapshotManager();
      List<TGetTableHistoryResultItem> result = new ArrayList<>();
      Iterator<Snapshot> snapshots = snapshotManager.snapshots();
      while (snapshots.hasNext()) {
        Snapshot snapshot = snapshots.next();
        long commitTime = snapshot.timeMillis();
        if (params.isSetFrom_time() && commitTime < params.getFrom_time()) continue;
        if (params.isSetBetween_start_time() && params.isSetBetween_end_time()
            && (commitTime < params.getBetween_start_time()
                || commitTime > params.getBetween_end_time())) {
          continue;
        }
        TGetTableHistoryResultItem resultItem = new TGetTableHistoryResultItem();
        resultItem.setCreation_time(commitTime);
        resultItem.setSnapshot_id(snapshot.id());
        // Paimon snapshots on the main branch form a linear history with
        // consecutive ids, so every live snapshot is an ancestor of the latest.
        if (snapshotManager.snapshotExists(snapshot.id() - 1)) {
          resultItem.setParent_id(snapshot.id() - 1);
        }
        resultItem.setIs_current_ancestor(true);
        result.add(resultItem);
      }
      historyResult.setResult(result);
      return historyResult;
    } catch (Exception ex) {
      throw new DatabaseNotFoundException("Failed to get snapshot: " + ex.getMessage());
    }
  }

  /**
   * Get HdfsFileFormat from a string, usually from table properties.
   * Returns PARQUET when 'format' is null. Returns null for invalid formats.
   */
  public static HdfsFileFormat getPaimonFileFormat(String format) {
    if ("PARQUET".equalsIgnoreCase(format) || format == null) {
      return HdfsFileFormat.PARQUET;
    } else if ("ORC".equalsIgnoreCase(format)) {
      return HdfsFileFormat.ORC;
    } else if ("AVRO".equalsIgnoreCase(format)) {
      return HdfsFileFormat.AVRO;
    }
    return null;
  }

  /**
   * A table is synchronized table if its Managed table or if its a external table with
   * <code>external.table.purge</code> property set to true.
   * We need to create/drop/etc. synchronized tables through the Paimon APIs as well.
   */
  public static boolean isSynchronizedTable(
      org.apache.hadoop.hive.metastore.api.Table msTbl) {
    com.google.common.base.Preconditions.checkState(isPaimonTable(msTbl));
    return isManagedTable(msTbl) || isExternalPurgeTable(msTbl);
  }

  /**
   * Returns if this metastore table has managed table type
   */
  public static boolean isManagedTable(org.apache.hadoop.hive.metastore.api.Table msTbl) {
    return msTbl.getTableType().equalsIgnoreCase(TableType.MANAGED_TABLE.toString());
  }

  /**
   * get the location for the newly created paimon table.
   */
  public static String getPaimonCatalogLocation(
      MetaStoreClientPool.MetaStoreClient msClient,
      org.apache.hadoop.hive.metastore.api.Table msTable) throws TException {
    TPaimonCatalog catalog = getTPaimonCatalog(msTable);
    if (catalog == TPaimonCatalog.HADOOP_CATALOG) {
      // Using catalog location to create table
      // We cannot set location for 'hadoop.catalog' table in SQL
      String location = msTable.getParameters().get(PAIMON_HADOOP_CATALOG_LOCATION);
      Identifier table_identifier = getTableIdentifier(msTable);
      return AbstractCatalog.newTableLocation(location, table_identifier).toString();
    } else {
      // Using normal location as 'hadoop.tables' table location and create
      // table
      return MetastoreShim.getPathForNewTable(
          msClient.getHiveClient().getDatabase(msTable.getDbName()), msTable);
    }
  }

  /**
   * Get Paimon table catalog location with 'paimon.catalog_location' when using
   * 'hadoop.catalog'
   */
  public static String getPaimonCatalogLocation(
      org.apache.hadoop.hive.metastore.api.Table msTable) {
    return msTable.getParameters().get(PAIMON_HADOOP_CATALOG_LOCATION);
  }

  /**
   * Get Paimon table catalog type from hms table properties
   * use HiveCatalog as default
   */
  public static TPaimonCatalog getTPaimonCatalog(
      org.apache.hadoop.hive.metastore.api.Table msTable) {
    return getTPaimonCatalog(msTable.getParameters());
  }

  /**
   * Get Paimon table catalog type from  properties
   * use HiveCatalog as default
   */
  public static TPaimonCatalog getTPaimonCatalog(Map<String, String> props) {
    return getTPaimonCatalog(props.get(PAIMON_CATALOG));
  }

  /**
   * Get Paimon table catalog type string. Null / {@code hive} → Hive catalog;
   * {@code hadoop} → Hadoop catalog; {@code rest} → REST catalog. Any other
   * value throws.
   */
  public static TPaimonCatalog getTPaimonCatalog(String catalog) {
    if (catalog == null || HIVE_CATALOG.equalsIgnoreCase(catalog)) {
      return TPaimonCatalog.HIVE_CATALOG;
    }
    if ("hadoop".equalsIgnoreCase(catalog)) {
      return TPaimonCatalog.HADOOP_CATALOG;
    }
    if (REST_CATALOG.equalsIgnoreCase(catalog)) {
      return TPaimonCatalog.REST_CATALOG;
    }
    throw new IllegalArgumentException(
        "Unknown paimon.catalog value '" + catalog
            + "'; expected hive, hadoop, or rest");
  }

  /**
   * Extract column names from string
   */
  public static List<String> extractColumnNames(String value) {
    return Arrays.stream(value.split(",")).
            map(String::toLowerCase).collect(Collectors.toList());
  }

  /**
   * Create catalog context from HMS table and location
   */
  public static CatalogContext catalogContext(
      org.apache.hadoop.hive.metastore.api.Table table, String location) {
    Options options = HiveUtils.extractCatalogConfig(hiveConf_);
    options.set(CoreOptions.PATH, location);
    table.getParameters().forEach(options::set);
    return CatalogContext.create(options, hiveConf_);
  }

  /**
   * Create catalog context from HMS table and location
   */
  public static String partitionSpecToString(final Map<String, String> spec) {
    List<String> speclist = spec.keySet()
                                .stream()
                                .map(k -> String.join("=", k, spec.get(k)))
                                .collect(Collectors.toList());
    return String.join("/", speclist);
  }

  /**
   * Get partition stats for the given fe paimon table.
   */
  public static TResultSet doGetTableStats(FePaimonTable table) {
    TResultSet result = new TResultSet();
    TResultSetMetadata resultSchema = new TResultSetMetadata();
    result.setSchema(resultSchema);
    result.setRows(new ArrayList<>());

    resultSchema.addToColumns(new TColumn("Number Of Rows", Type.BIGINT.toThrift()));
    resultSchema.addToColumns(new TColumn("Number Of Bytes", Type.BIGINT.toThrift()));
    TTableStats stats = table.getTTableStats();
    {
      TResultRowBuilder builder = new TResultRowBuilder();
      builder.add(stats.getNum_rows());
      builder.add(stats.getTotal_file_bytes());
      result.addToRows(builder.get());
    }
    return result;
  }

  public static long localMillisToUTCMillis(long epochMillis) {
    ZoneId zone = ZoneId.systemDefault();
    ZoneOffset offset = zone.getRules().getOffset(Instant.now());
    return epochMillis + offset.getTotalSeconds() * 1000L;
  }

  /**
   * Get partition stats for the given fe paimon table.
   */
  public static TResultSet doGetPartitionStats(FePaimonTable table) {
    TResultSet result = new TResultSet();
    TResultSetMetadata resultSchema = new TResultSetMetadata();
    result.setSchema(resultSchema);
    result.setRows(new ArrayList<>());

    resultSchema.addToColumns(new TColumn("Partition", Type.STRING.toThrift()));
    resultSchema.addToColumns(new TColumn("Number Of Rows", Type.BIGINT.toThrift()));
    resultSchema.addToColumns(new TColumn("Number Of Files", Type.BIGINT.toThrift()));
    resultSchema.addToColumns(new TColumn("Number Of Bytes", Type.BIGINT.toThrift()));
    resultSchema.addToColumns(new TColumn("Last Creation Time", Type.BIGINT.toThrift()));

    List<Partition> partitions =
        CatalogUtils.listPartitionsFromFileSystem(table.getPaimonApiTable());
    for (Partition partition : partitions) {
      TResultRowBuilder builder = new TResultRowBuilder();
      builder.add(partitionSpecToString(partition.spec()));
      builder.add(partition.recordCount());
      builder.add(partition.fileCount());
      builder.add(partition.fileSizeInBytes());
      // epoch millis obtained via paimon api is from LocalDateTime
      // with default timezone. Different time zone will yield different values,
      // will remove default timezone offset for the epoch millis obtained via
      // piamon api.
      builder.add(localMillisToUTCMillis(partition.lastFileCreationTime()));
      result.addToRows(builder.get());
    }
    return result;
  }

  public static int getFieldIndexByNameIgnoreCase(RowType rowType, String fieldName) {
    for (int i = 0; i < rowType.getFields().size(); ++i) {
      if (rowType.getFields().get(i).name().equalsIgnoreCase(fieldName)) { return i; }
    }
    return -1;
  }

  private static Optional<Predicate> extractPartitionFilter(
      Table table, TShowFilesParams request) {
    Iterator<java.util.List<org.apache.impala.thrift.TPartitionKeyValue>> iter =
        request.getPartition_setIterator();
    PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
    List<Predicate> predicates =
        request.getPartition_set()
            .parallelStream()
            .map(l
                -> PredicateBuilder.and(
                    l.stream()
                        .map(kv
                            -> predicateBuilder.equal(getFieldIndexByNameIgnoreCase(
                                                          table.rowType(), kv.getName()),
                                kv.getValue()))
                        .collect(Collectors.toList())))
            .collect(Collectors.toList());
    if (!predicates.isEmpty()) {
      return Optional.of(PredicateBuilder.or(predicates));
    } else {
      return Optional.empty();
    }
  }

  /**
   * Get files for the given fe paimon table.
   */
  public static TResultSet doGetTableFiles(
      FePaimonTable paimon_table, TShowFilesParams request) {
    Table table = paimon_table.getPaimonApiTable();
    TResultSet result = new TResultSet();
    TResultSetMetadata resultSchema = new TResultSetMetadata();
    result.setSchema(resultSchema);
    resultSchema.addToColumns(new TColumn("Path", Type.STRING.toThrift()));
    resultSchema.addToColumns(new TColumn("Size", Type.STRING.toThrift()));
    resultSchema.addToColumns(new TColumn("Partition", Type.STRING.toThrift()));
    resultSchema.addToColumns(new TColumn("EC Policy", Type.STRING.toThrift()));
    resultSchema.addToColumns(new TColumn("Type", Type.STRING.toThrift()));
    ReadBuilder readBuilder = table.newReadBuilder();
    result.setRows(new ArrayList<>());
    if (request.isSetPartition_set()) {
      Optional<Predicate> predicate = extractPartitionFilter(table, request);
      if (predicate.isPresent()) {
        readBuilder = readBuilder.withFilter(predicate.get());
      }
    }

    TableScan.Plan plan = readBuilder.newScan().plan();

    Options options = Options.fromMap(table.options());

    List<String> showPartKeys = table.partitionKeys();
    InternalRowPartitionComputer computer =
        showPartKeys == null || showPartKeys.isEmpty() ? null :
            partitionComputer(table, showPartKeys, options);

    for (Split split : plan.splits()) {
      if (!(split instanceof DataSplit)) continue;
      DataSplit dataSplit = (DataSplit) split;
      Optional<List<RawFile>> rawFiles = dataSplit.convertToRawFiles();
      if (rawFiles.isPresent()) {
        for (RawFile rawFile : rawFiles.get()) {
          TResultRowBuilder builder = new TResultRowBuilder();
          builder.add(rawFile.path());
          builder.add(PrintUtils.printBytes(rawFile.fileSize()));
          builder.add(computer == null ? "" :
              partitionSpecToString(computer.generatePartValues(dataSplit.partition())));
          builder.add(FileSystemUtil.getErasureCodingPolicy(
              new org.apache.hadoop.fs.Path(rawFile.path())));
          builder.add("DATA");
          result.addToRows(builder.get());
        }
      }
      if (split.deletionFiles().isPresent()) {
        for (DeletionFile deletionFile : split.deletionFiles().get()) {
          if (deletionFile == null) break;
          TResultRowBuilder builder = new TResultRowBuilder();
          builder.add(deletionFile.path());
          builder.add(PrintUtils.printBytes(deletionFile.length()));
          builder.add(computer == null ? "" :
              partitionSpecToString(computer.generatePartValues(dataSplit.partition())));
          builder.add(FileSystemUtil.getErasureCodingPolicy(
              new org.apache.hadoop.fs.Path(deletionFile.path())));
          builder.add("DELETE");
          result.addToRows(builder.get());
        }
      }
    }
    return result;
  }

  /**
   * convert paimon api table schema to impala columns
   */
  public static List<Column> toImpalaColumn(Table table) throws ImpalaRuntimeException {
    RowType rowType = table.rowType();
    List<DataField> dataFields = rowType.getFields();
    List<String> partitionKeys = table.partitionKeys()
                                     .stream()
                                     .map(String::toLowerCase)
                                     .collect(Collectors.toList());
    List<Column> impalaFields = convertToImpalaSchema(rowType);
    List<Column> impalaNonPartitionedFields = Lists.newArrayList();
    List<Column> impalaPartitionedFields = Lists.newArrayList();
    List<Column> columns = Lists.newArrayList();
    // lookup the clustering columns
    for (String name : partitionKeys) {
      int colIndex = PaimonUtil.getFieldIndexByNameIgnoreCase(rowType, name);
      Preconditions.checkArgument(colIndex >= 0);
      impalaPartitionedFields.add(impalaFields.get(colIndex));
    }
    // put non-clustering columns in natural order
    for (int i = 0; i < dataFields.size(); i++) {
      if (!partitionKeys.contains(dataFields.get(i).name().toLowerCase())) {
        impalaNonPartitionedFields.add(impalaFields.get(i));
      }
    }

    int colPos = 0;
    for (Column col : impalaPartitionedFields) {
      col.setPosition(colPos++);
      columns.add(col);
    }
    for (Column col : impalaNonPartitionedFields) {
      col.setPosition(colPos++);
      columns.add(col);
    }
    return columns;
  }

  /**
   * Clustering-column count written into the thrift descriptor. NATIVE_HDFS
   * denormalizes partition values per file, so the backend must not treat
   * Paimon partition keys as classic HDFS clustering columns.
   */
  public static int nativeHdfsClusteringCols(FePaimonTable table, int clusteringCols) {
    return PaimonNativeHdfsDescriptor.isEnabled(table) ? 0 : clusteringCols;
  }

  /**
   * Attaches a synthetic {@link THdfsTable} when this thread has enabled the
   * NATIVE_HDFS descriptor. JNI and paimon-cpp leave {@code hdfsTable} unset.
   */
  public static void setSyntheticHdfsTableIfEnabled(
      FePaimonTable table, org.apache.impala.thrift.TTableDescriptor desc) {
    if (!PaimonNativeHdfsDescriptor.isEnabled(table)) return;
    if (!(table.getPaimonApiTable() instanceof DataTable)) return;
    desc.setHdfsTable(createSyntheticTHdfsTable(table));
  }

  /**
   * Maps a Paimon file-format string ({@code parquet}, {@code orc}, {@code avro})
   * to an HDFS format. Unknown values return null.
   */
  public static HdfsFileFormat toHdfsFileFormatOrNull(String paimonFormat) {
    if (paimonFormat == null || paimonFormat.isEmpty()) return null;
    switch (paimonFormat.toLowerCase(Locale.ROOT)) {
      case "parquet": return HdfsFileFormat.PARQUET;
      case "orc": return HdfsFileFormat.ORC;
      case "avro": return HdfsFileFormat.AVRO;
      default: return null;
    }
  }

  public static HdfsFileFormat toHdfsFileFormat(String paimonFormat)
      throws ImpalaRuntimeException {
    HdfsFileFormat format = toHdfsFileFormatOrNull(paimonFormat);
    if (format == null) {
      throw new ImpalaRuntimeException(
          "Paimon HDFS scan unsupported format: " + paimonFormat);
    }
    return format;
  }

  public static THdfsFileFormat toTHdfsFileFormat(HdfsFileFormat format) {
    switch (format) {
      case ORC: return THdfsFileFormat.ORC;
      case AVRO: return THdfsFileFormat.AVRO;
      case PARQUET: return THdfsFileFormat.PARQUET;
      default:
        throw new IllegalArgumentException(
            "No THdfsFileFormat for Paimon format " + format);
    }
  }

  public static byte toFbPaimonFileFormat(HdfsFileFormat format) {
    switch (format) {
      case PARQUET: return FbPaimonDataFileFormat.PARQUET;
      case ORC: return FbPaimonDataFileFormat.ORC;
      case AVRO: return FbPaimonDataFileFormat.AVRO;
      default:
        throw new IllegalArgumentException(
            "No Paimon FlatBuffer format for " + format);
    }
  }

  /**
   * Minimal {@link THdfsTable} for a future NATIVE_HDFS scan. One synthetic
   * partition (id 0) at the table location with an empty file list. The
   * partition file format is only a shell (the table option, or Parquet when
   * the option is not Parquet/ORC/Avro). Per-file format is stored on
   * {@link FbPaimonSplitMetadata}.
   */
  public static THdfsTable createSyntheticTHdfsTable(FePaimonTable table) {
    Preconditions.checkState(table.getPaimonApiTable() instanceof DataTable);
    DataTable dataTable = (DataTable) table.getPaimonApiTable();
    String location = dataTable.location().toString();
    HdfsFileFormat shell = toHdfsFileFormatOrNull(
        new CoreOptions(dataTable.options()).fileFormatString());
    if (shell == null) shell = HdfsFileFormat.PARQUET;
    THdfsPartition part = new THdfsPartition();
    part.setId(0L);
    THdfsPartitionLocation loc = new THdfsPartitionLocation();
    loc.setPrefix_index(-1);
    loc.setSuffix(location);
    part.setLocation(loc);
    THdfsStorageDescriptor sd = new THdfsStorageDescriptor();
    sd.setFileFormat(toTHdfsFileFormat(shell));
    sd.setBlockSize(0);
    part.setHdfs_storage_descriptor(sd);
    part.setPartitionKeyExprs(Lists.newArrayList());
    Map<Long, THdfsPartition> partitions = new HashMap<>();
    partitions.put(0L, part);
    THdfsTable hdfsTable = new THdfsTable(location, table.getColumnNames(),
        MetaStoreUtil.DEFAULT_NULL_PARTITION_KEY_VALUE,
        FeFsTable.DEFAULT_NULL_COLUMN_VALUE, partitions, part);
    // Name-based reader schema. Unused by Parquet and ORC scanners. Avro
    // scans fail closed in the scan node when this cannot be built.
    // The backend parses the schema for every scan, and rejects Avro arrays and maps.
    // Tables with such columns only get the schema when their format is Avro.
    String avroSchema = PaimonAvroSchemas.tryReaderSchemaJson(table);
    if (avroSchema != null && (shell == HdfsFileFormat.AVRO
        || !hasCollectionColumn(table))) {
      hdfsTable.setAvroSchema(avroSchema);
    }
    return hdfsTable;
  }

  private static boolean hasCollectionColumn(FePaimonTable table) {
    for (Column col : table.getColumns()) {
      if (containsCollection(col.getType())) return true;
    }
    return false;
  }

  private static boolean containsCollection(Type type) {
    if (type.isCollectionType()) return true;
    if (type.isStructType()) {
      for (StructField field : ((StructType) type).getFields()) {
        if (containsCollection(field.getType())) return true;
      }
    }
    return false;
  }

  /**
   * FlatBuffer-encoded {@link FbPaimonDeletionVector}. {@code length} is
   * Paimon {@code DeletionFile.length()}. {@code cardinality} is the number of
   * deleted positions, or 0 when the index does not store it.
   */
  public static ByteBuffer createFbPaimonDeletionVector(
      String path, long offset, long length, long cardinality) {
    Preconditions.checkNotNull(path);
    FlatBufferBuilder fbb = new FlatBufferBuilder();
    int pathOffset = fbb.createString(path);
    fbb.finish(FbPaimonDeletionVector.createFbPaimonDeletionVector(
        fbb, pathOffset, offset, length, cardinality));
    return finishedCopy(fbb);
  }

  /**
   * Partition-value computer for {@link DataSplit#partition()}. That row
   * contains only partition columns, so the computer uses the projected
   * partition {@link RowType}.
   */
  private static InternalRowPartitionComputer partitionComputer(
      Table table, List<String> partKeys, Options options) {
    RowType partType = table.rowType().project(partKeys);
    return new InternalRowPartitionComputer(options.get(PARTITION_DEFAULT_NAME),
        partType, partKeys.toArray(new String[0]),
        options.get(PARTITION_GENERATE_LEGACY_NAME));
  }

  /**
   * {@link FbSplitFileMetadata} for one raw file. Includes that file's format,
   * schema id, and row count even when the table is unpartitioned. A null
   * {@code deletionFile} leaves the DV reference unset.
   */
  public static ByteBuffer createFbPaimonSplitFileMetadata(
      Table table, DataSplit dataSplit, RawFile rawFile, DeletionFile deletionFile)
      throws ImpalaRuntimeException {
    Preconditions.checkNotNull(table);
    Preconditions.checkNotNull(dataSplit);
    Preconditions.checkNotNull(rawFile);
    HdfsFileFormat format = toHdfsFileFormat(rawFile.format());
    FlatBufferBuilder fbb = new FlatBufferBuilder();
    int valuesOffset = partitionValuesOffset(fbb, table, dataSplit);
    int dvOffset = 0;
    if (deletionFile != null) {
      long cardinality = deletionFile.cardinality() == null ?
          0L : deletionFile.cardinality();
      int dvPath = fbb.createString(deletionFile.path());
      dvOffset = FbPaimonDeletionVector.createFbPaimonDeletionVector(
          fbb, dvPath, deletionFile.offset(), deletionFile.length(), cardinality);
    }
    FbPaimonSplitMetadata.startFbPaimonSplitMetadata(fbb);
    if (valuesOffset != 0) {
      FbPaimonSplitMetadata.addPartitionValues(fbb, valuesOffset);
    }
    FbPaimonSplitMetadata.addFileFormat(fbb, toFbPaimonFileFormat(format));
    FbPaimonSplitMetadata.addSchemaId(fbb, rawFile.schemaId());
    FbPaimonSplitMetadata.addRowCount(fbb, rawFile.rowCount());
    if (dvOffset != 0) FbPaimonSplitMetadata.addDeletionVector(fbb, dvOffset);
    int paimonOffset = FbPaimonSplitMetadata.endFbPaimonSplitMetadata(fbb);
    FbSplitFileMetadata.startFbSplitFileMetadata(fbb);
    FbSplitFileMetadata.addPaimonMetadata(fbb, paimonOffset);
    fbb.finish(FbSplitFileMetadata.endFbSplitFileMetadata(fbb));
    return finishedCopy(fbb);
  }

  private static int partitionValuesOffset(
      FlatBufferBuilder fbb, Table table, DataSplit dataSplit) {
    List<String> partKeys = table.partitionKeys();
    if (partKeys == null || partKeys.isEmpty()) return 0;
    Options options = Options.fromMap(table.options());
    InternalRowPartitionComputer computer =
        partitionComputer(table, partKeys, options);
    LinkedHashMap<String, String> partMap =
        computer.generatePartValues(dataSplit.partition());
    int[] valueOffsets = new int[partKeys.size()];
    for (int i = 0; i < partKeys.size(); ++i) {
      String key = partKeys.get(i);
      int fieldId = table.rowType().getField(key).id();
      String lit = partMap.get(key);
      boolean isNull = lit == null || lit.equals(options.get(PARTITION_DEFAULT_NAME));
      int valueVec = 0;
      if (!isNull) {
        byte[] bytes = lit.getBytes(StandardCharsets.UTF_8);
        valueVec = FbPaimonPartitionValue.createValueVector(fbb, bytes);
      }
      valueOffsets[i] = FbPaimonPartitionValue.createFbPaimonPartitionValue(
          fbb, fieldId, valueVec, isNull);
    }
    return FbPaimonSplitMetadata.createPartitionValuesVector(fbb, valueOffsets);
  }

  /**
   * {@link FbPaimonMergeSplit} for one {@link DataSplit}. File order and
   * level are preserved. Level 0 files stay separate entries.
   */
  public static ByteBuffer createFbPaimonMergeSplit(
      Table table, DataSplit dataSplit, long splitId) {
    Preconditions.checkNotNull(table);
    Preconditions.checkNotNull(dataSplit);
    FlatBufferBuilder fbb = new FlatBufferBuilder();
    List<DataFileMeta> files = dataSplit.dataFiles() == null
        ? Lists.newArrayList() : dataSplit.dataFiles();
    List<DeletionFile> dels = dataSplit.deletionFiles().orElse(null);
    int[] fileOffsets = new int[files.size()];
    for (int i = 0; i < files.size(); ++i) {
      DataFileMeta meta = files.get(i);
      String path = meta.fileName();
      if (dataSplit.bucketPath() != null) {
        path = dataSplit.bucketPath() + "/" + meta.fileName();
      }
      int pathOff = fbb.createString(path);
      String format = meta.fileFormat() == null ? "parquet" : meta.fileFormat();
      int formatOff = fbb.createString(format.toLowerCase(Locale.ROOT));
      int dvOff = 0;
      if (dels != null && i < dels.size() && dels.get(i) != null) {
        DeletionFile del = dels.get(i);
        long card = del.cardinality() == null ? 0L : del.cardinality();
        int dvPath = fbb.createString(del.path());
        dvOff = FbPaimonDeletionVector.createFbPaimonDeletionVector(
            fbb, dvPath, del.offset(), del.length(), card);
      }
      FbPaimonMergeFile.startFbPaimonMergeFile(fbb);
      FbPaimonMergeFile.addPath(fbb, pathOff);
      FbPaimonMergeFile.addOffset(fbb, 0L);
      FbPaimonMergeFile.addLength(fbb, meta.fileSize());
      FbPaimonMergeFile.addFileSize(fbb, meta.fileSize());
      FbPaimonMergeFile.addFileFormat(fbb, formatOff);
      FbPaimonMergeFile.addSchemaId(fbb, (int) meta.schemaId());
      FbPaimonMergeFile.addLevel(fbb, meta.level());
      FbPaimonMergeFile.addFileIndex(fbb, i);
      if (dvOff != 0) FbPaimonMergeFile.addDeletionVector(fbb, dvOff);
      fileOffsets[i] = FbPaimonMergeFile.endFbPaimonMergeFile(fbb);
    }
    int filesVec = FbPaimonMergeSplit.createFilesVector(fbb, fileOffsets);
    int partVec = partitionValuesOffset(fbb, table, dataSplit);
    String engine = "deduplicate";
    if (table.options() != null) {
      String opt = table.options().get(CoreOptions.MERGE_ENGINE.key());
      if (opt != null && !opt.isEmpty()) {
        engine = opt.toLowerCase(Locale.ROOT);
      }
    }
    int engineOff = fbb.createString(engine);
    FbPaimonMergeSplit.startFbPaimonMergeSplit(fbb);
    FbPaimonMergeSplit.addSplitId(fbb, splitId);
    FbPaimonMergeSplit.addBucket(fbb, dataSplit.bucket());
    FbPaimonMergeSplit.addMergeEngine(fbb, engineOff);
    if (partVec != 0) FbPaimonMergeSplit.addPartitionValues(fbb, partVec);
    FbPaimonMergeSplit.addFiles(fbb, filesVec);
    fbb.finish(FbPaimonMergeSplit.endFbPaimonMergeSplit(fbb));
    return finishedCopy(fbb);
  }

  private static ByteBuffer finishedCopy(FlatBufferBuilder fbb) {
    ByteBuffer bb = fbb.dataBuffer().slice();
    ByteBuffer copy = ByteBuffer.allocate(bb.remaining());
    copy.put(bb);
    return (ByteBuffer) copy.flip();
  }
}

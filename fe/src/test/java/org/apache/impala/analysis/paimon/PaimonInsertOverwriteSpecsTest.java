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

package org.apache.impala.analysis.paimon;

import static org.junit.Assert.assertEquals;
import org.apache.impala.analysis.InsertStmt;
import org.apache.impala.catalog.paimon.PaimonCrossPartitionStatementMode;
import org.apache.impala.catalog.paimon.PaimonOverwriteSpec;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.nio.file.Files;

public class PaimonInsertOverwriteSpecsTest {
  @Test
  public void crossPartitionStaticOverwriteIsScopedStatic() throws Exception {
    FileStoreTable table = createKeyDynamicTable();
    InsertStmt insert = Mockito.mock(InsertStmt.class);
    Mockito.when(insert.isOverwrite()).thenReturn(true);
    Mockito.when(insert.isStaticPartitionTarget()).thenReturn(true);
    org.apache.impala.analysis.PartitionKeyValue pkv =
        Mockito.mock(org.apache.impala.analysis.PartitionKeyValue.class);
    Mockito.when(pkv.getColName()).thenReturn("dt");
    Mockito.when(pkv.getLiteralValue())
        .thenReturn(new org.apache.impala.analysis.StringLiteral("p1"));
    Mockito.when(insert.getPartitionKeyValues())
        .thenReturn(java.util.Collections.singletonList(pkv));
    PaimonOverwriteSpec spec = PaimonInsertOverwriteSpecs.resolve(insert, table);
    assertEquals(PaimonOverwriteSpec.Scope.STATIC_PARTITION, spec.getScope());
    assertEquals(PaimonCrossPartitionStatementMode.OVERWRITE_SCOPED,
        PaimonCrossPartitionStatementMode.fromOverwriteSpec(spec));
  }

  @Test
  public void crossPartitionDynamicClauseIsScopedDynamic() throws Exception {
    FileStoreTable table = createKeyDynamicTable();
    InsertStmt insert = Mockito.mock(InsertStmt.class);
    Mockito.when(insert.isOverwrite()).thenReturn(true);
    Mockito.when(insert.isStaticPartitionTarget()).thenReturn(false);
    Mockito.when(insert.getPartitionKeyValues())
        .thenReturn(java.util.Collections.singletonList(
            new org.apache.impala.analysis.PartitionKeyValue("dt", null)));
    assertEquals(PaimonOverwriteSpec.Scope.DYNAMIC_PARTITION,
        PaimonInsertOverwriteSpecs.resolve(insert, table).getScope());
  }

  @Test
  public void crossPartitionPartitionlessOverwriteIsWholeTable() throws Exception {
    FileStoreTable table = createKeyDynamicTable();
    InsertStmt insert = Mockito.mock(InsertStmt.class);
    Mockito.when(insert.isOverwrite()).thenReturn(true);
    Mockito.when(insert.isStaticPartitionTarget()).thenReturn(false);
    Mockito.when(insert.getPartitionKeyValues()).thenReturn(null);
    PaimonOverwriteSpec spec = PaimonInsertOverwriteSpecs.resolve(insert, table);
    assertEquals(PaimonOverwriteSpec.Scope.WHOLE_TABLE, spec.getScope());
    assertEquals(PaimonCrossPartitionStatementMode.OVERWRITE_WHOLE_TABLE,
        PaimonCrossPartitionStatementMode.fromOverwriteSpec(spec));
  }

  @Test
  public void appendOnlyPartitionedTableUsesDynamicOverwrite() throws Exception {
    FileStoreTable table = createAppendOnlyPartitionedTable();
    InsertStmt insert = Mockito.mock(InsertStmt.class);
    Mockito.when(insert.isOverwrite()).thenReturn(true);
    Mockito.when(insert.isStaticPartitionTarget()).thenReturn(false);
    assertEquals(PaimonOverwriteSpec.Scope.DYNAMIC_PARTITION,
        PaimonInsertOverwriteSpecs.resolve(insert, table).getScope());
  }

  @Test
  public void hashFixedPartitionedPkKeepsDynamicOverwrite() throws Exception {
    FileStoreTable table = createPartitionInPkTable();
    InsertStmt insert = Mockito.mock(InsertStmt.class);
    Mockito.when(insert.isOverwrite()).thenReturn(true);
    Mockito.when(insert.isStaticPartitionTarget()).thenReturn(false);
    assertEquals(PaimonOverwriteSpec.Scope.DYNAMIC_PARTITION,
        PaimonInsertOverwriteSpecs.resolve(insert, table).getScope());
  }

  private static FileStoreTable createKeyDynamicTable() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .column("dt", DataTypes.STRING())
        .primaryKey("id")
        .partitionKeys("dt")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    return createTable(schema, "cp-ow-a");
  }

  private static FileStoreTable createAppendOnlyPartitionedTable() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .column("dt", DataTypes.STRING())
        .column("hh", DataTypes.INT())
        .partitionKeys("dt", "hh")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    return createTable(schema, "append-ow");
  }

  private static FileStoreTable createPartitionInPkTable() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .column("dt", DataTypes.STRING().notNull())
        .primaryKey("id", "dt")
        .partitionKeys("dt")
        .option(CoreOptions.BUCKET.key(), "2")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    return createTable(schema, "cp-ow-b");
  }

  private static FileStoreTable createTable(Schema schema, String warehouseSuffix)
      throws Exception {
    File warehouse = Files.createTempDirectory(warehouseSuffix).toFile();
    Options options = new Options();
    options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
    Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
    catalog.createDatabase("db", true);
    catalog.createTable(Identifier.create("db", "t"), schema, false);
    return (FileStoreTable) catalog.getTable(Identifier.create("db", "t"));
  }
}
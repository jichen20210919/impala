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

package org.apache.impala.util.paimon;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;

/**
 * Test-only helper that opens a Paimon table path with Impala's bundled Paimon 2.1.0
 * runtime and prints every row as a deterministic {@code col=val} line to stdout.
 *
 * <p>Usage: {@code PaimonSdkTableReaderMain <table-path>}
 */
public final class PaimonSdkTableReaderMain {
  private PaimonSdkTableReaderMain() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1 || args[0].isEmpty()) {
      System.err.println("Usage: PaimonSdkTableReaderMain <table-path>");
      System.exit(2);
    }
    String tablePath = args[0];
    Options options = new Options();
    options.set(CoreOptions.PATH, tablePath);
    Configuration hadoopConf = new Configuration();
    CatalogContext context = CatalogContext.create(options, hadoopConf);
    FileStoreTable table = FileStoreTableFactory.create(context);
    RowType rowType = table.rowType();
    List<DataField> fields = rowType.getFields();

    ReadBuilder readBuilder = table.newReadBuilder();
    List<Split> splits = readBuilder.newScan().plan().splits();
    TableRead read = readBuilder.newRead();
    List<String> lines = new ArrayList<>();
    try (RecordReader<InternalRow> reader = read.createReader(splits)) {
      reader.forEachRemaining(row -> lines.add(formatRow(fields, row)));
    }
    Collections.sort(lines);
    for (String line : lines) {
      System.out.println(line);
    }
  }

  private static String formatRow(List<DataField> fields, InternalRow row) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < fields.size(); i++) {
      if (i > 0) sb.append('|');
      sb.append(fields.get(i).name()).append('=');
      sb.append(formatFieldValue(fields.get(i), row, i));
    }
    return sb.toString();
  }

  /**
   * TIMESTAMP_LTZ values are rendered as {@code utc_micros:<epoch-micros>} so e2e tests
   * can compare against java.time without depending on Paimon's default toString().
   */
  static String formatFieldValue(DataField field, InternalRow row, int index) {
    if (row.isNullAt(index)) return "NULL";
    DataType type = field.type();
    if (type instanceof LocalZonedTimestampType) {
      int precision = ((LocalZonedTimestampType) type).getPrecision();
      Timestamp ts = row.getTimestamp(index, precision);
      long micros = ts.getMillisecond() * 1000L + ts.getNanoOfMillisecond() / 1000;
      return "utc_micros:" + micros;
    }
    Object value = InternalRowUtils.get(row, index, type);
    return value == null ? "NULL" : value.toString();
  }
}

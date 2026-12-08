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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.apache.impala.catalog.paimon;

import org.apache.avro.Schema;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.StructField;
import org.apache.impala.catalog.StructType;
import org.apache.impala.catalog.Type;
import org.apache.impala.util.AvroSchemaConverter;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Paimon Avro reader schema and evolution checks for NATIVE_HDFS.
 * Resolution follows Impala's name, default, and promotion rules. Iceberg
 * {@code field-id} properties are not emitted. A rename or a name that
 * belongs to a different field id is rejected: those mappings are ambiguous
 * without per-file field ids.
 */
public final class PaimonAvroSchemas {
  /** Same literals as {@code PaimonNativeHdfsReadEligibility}. */
  private static final String UNSUPPORTED_FILE_SCHEMA = "UNSUPPORTED_FILE_SCHEMA";
  private static final String UNSUPPORTED_PHYSICAL_TYPE = "UNSUPPORTED_PHYSICAL_TYPE";

  private PaimonAvroSchemas() {}

  /**
   * JSON reader schema for {@code table}, or null when it cannot be built.
   * Field order matches {@link FePaimonTable#getColumns()}. Names are the
   * Paimon field names so mixed-case files match. Nested records use those
   * names too. Each field is a null union with a null default, which is how
   * the Avro scanner fills a column missing from the writer schema.
   */
  public static String tryReaderSchemaJson(FePaimonTable table) {
    try {
      List<Column> columns = table.getColumns();
      if (columns == null || columns.isEmpty()) return null;
      if (!(table.getPaimonApiTable() instanceof DataTable)) return null;
      RowType rowType = table.getPaimonApiTable().rowType();
      List<Schema.Field> fields = new ArrayList<>();
      int[] recordSeq = new int[] {0};
      for (Column column : columns) {
        if (column.getType() == null || !column.getType().isValid()) return null;
        DataField paimonField = findField(rowType.getFields(), column.getName());
        if (paimonField == null) return null;
        Schema fieldSchema = toAvro(
            column.getType(), paimonField.type(), recordSeq);
        fields.add(new Schema.Field(
            paimonField.name(), fieldSchema, column.getComment(), Schema.NULL_VALUE));
      }
      Schema record = Schema.createRecord("paimon_reader", null, null, false);
      record.setFields(fields);
      return record.toString();
    } catch (RuntimeException e) {
      return null;
    }
  }

  /**
   * Scalar record used by tests. {@code names} are written as Avro field
   * names with no {@code field-id}.
   */
  public static String recordJson(List<String> names, List<Type> types) {
    List<Schema.Field> fields = new ArrayList<>();
    for (int i = 0; i < names.size(); ++i) {
      fields.add(new Schema.Field(names.get(i),
          AvroSchemaConverter.avroSchemaForColumn(types.get(i)),
          null, Schema.NULL_VALUE));
    }
    Schema record = Schema.createRecord("paimon_reader", null, null, false);
    record.setFields(fields);
    return record.toString();
  }

  /**
   * Type and case-collision check for the current schema. Null when the
   * reader schema can be named without Iceberg field ids.
   */
  public static String readerRejection(DataTable table) {
    if (table == null) return null;
    List<DataField> fields = fieldsOf(table);
    String types = unsupportedTypes(fields);
    if (types != null) return types;
    return ambiguousNames(fields);
  }

  /**
   * Null when {@code schemaId} matches the current schema or evolves only by
   * names, defaults, and promotions the Avro scanner already accepts.
   */
  public static String fileEvolutionRejection(DataTable table, long schemaId) {
    if (!(table instanceof FileStoreTable)) {
      return schemaReason("avro-schema-id:" + schemaId);
    }
    TableSchema current = ((FileStoreTable) table).schema();
    if (schemaId == current.id()) return null;
    TableSchema fileSchema;
    try {
      fileSchema = table.schemaManager().schema(schemaId);
    } catch (RuntimeException e) {
      return schemaReason("avro-schema-id:" + schemaId);
    }
    return evolutionReason(current, fileSchema);
  }

  /** Name and promotion check between the current schema and one file schema. */
  public static String evolutionReason(TableSchema current, TableSchema file) {
    if (current == null || file == null) return schemaReason("avro-schema");
    return compareFields(current.fields(), file.fields());
  }

  private static List<DataField> fieldsOf(DataTable table) {
    if (table instanceof FileStoreTable) {
      return ((FileStoreTable) table).schema().fields();
    }
    return table.rowType().getFields();
  }

  private static String unsupportedTypes(List<DataField> fields) {
    if (fields == null) return null;
    for (DataField field : fields) {
      String reason = unsupportedType(field.type(), field.name());
      if (reason != null) return reason;
    }
    return null;
  }

  private static String unsupportedType(DataType type, String name) {
    if (type == null) return typeReason("avro:unknown:" + name);
    DataTypeRoot root = type.getTypeRoot();
    switch (root) {
      case BOOLEAN:
      case INTEGER:
      case BIGINT:
      case FLOAT:
      case DOUBLE:
      case DATE:
      case DECIMAL:
      case CHAR:
      case VARCHAR:
        return null;
      case ARRAY:
        return unsupportedType(((ArrayType) type).getElementType(), name);
      case MAP: {
        MapType map = (MapType) type;
        if (!isString(map.getKeyType().getTypeRoot())) {
          return typeReason("avro:map-key:" + name);
        }
        return unsupportedType(map.getValueType(), name);
      }
      case ROW:
        return unsupportedTypes(((RowType) type).getFields());
      default:
        return typeReason("avro:" + root.name().toLowerCase(Locale.ROOT) + ":" + name);
    }
  }

  private static String ambiguousNames(List<DataField> fields) {
    if (fields == null) return null;
    Set<String> lower = new HashSet<>();
    for (DataField field : fields) {
      String key = field.name().toLowerCase(Locale.ROOT);
      if (!lower.add(key)) {
        return schemaReason("avro-ambiguous-name:" + field.name());
      }
      if (field.type().getTypeRoot() == DataTypeRoot.ROW) {
        String nested = ambiguousNames(((RowType) field.type()).getFields());
        if (nested != null) return nested;
      }
    }
    return null;
  }

  private static String compareFields(List<DataField> current, List<DataField> file) {
    Map<Integer, DataField> byId = new HashMap<>();
    Map<String, DataField> byName = new HashMap<>();
    if (file != null) {
      for (DataField field : file) {
        byId.put(field.id(), field);
        byName.put(field.name(), field);
      }
    }
    if (current == null) return null;
    for (DataField cur : current) {
      DataField old = byId.get(cur.id());
      DataField named = byName.get(cur.name());
      if (old == null) {
        if (named != null) {
          return schemaReason("avro-ambiguous-name:" + cur.name());
        }
        if (!hasReaderDefault(cur)) {
          return schemaReason("avro-missing-default:" + cur.name());
        }
        continue;
      }
      if (!old.name().equals(cur.name())) {
        return schemaReason("avro-rename:" + old.name());
      }
      if (named != null && named.id() != cur.id()) {
        return schemaReason("avro-ambiguous-name:" + cur.name());
      }
      String promo = promotionReason(old.type(), cur.type(), cur.name());
      if (promo != null) return promo;
    }
    return null;
  }

  /** Nullable columns can use the reader null default. Required columns cannot. */
  private static boolean hasReaderDefault(DataField field) {
    if (field.type().isNullable()) return true;
    String value = field.defaultValue();
    return value != null && !value.isEmpty();
  }

  private static String promotionReason(DataType from, DataType to, String name) {
    DataTypeRoot writer = from.getTypeRoot();
    DataTypeRoot reader = to.getTypeRoot();
    if (writer == DataTypeRoot.ROW && reader == DataTypeRoot.ROW) {
      return compareFields(((RowType) to).getFields(), ((RowType) from).getFields());
    }
    if (writer == DataTypeRoot.ARRAY && reader == DataTypeRoot.ARRAY) {
      return promotionReason(((ArrayType) from).getElementType(),
          ((ArrayType) to).getElementType(), name);
    }
    if (writer == DataTypeRoot.MAP && reader == DataTypeRoot.MAP) {
      String key = promotionReason(((MapType) from).getKeyType(),
          ((MapType) to).getKeyType(), name);
      if (key != null) return key;
      return promotionReason(((MapType) from).getValueType(),
          ((MapType) to).getValueType(), name);
    }
    if (writer == DataTypeRoot.DECIMAL && reader == DataTypeRoot.DECIMAL) {
      DecimalType fromDec = (DecimalType) from;
      DecimalType toDec = (DecimalType) to;
      if (fromDec.getPrecision() != toDec.getPrecision()
          || fromDec.getScale() != toDec.getScale()) {
        return schemaReason("avro-decimal:" + name);
      }
      return null;
    }
    int writerRank = numericRank(writer);
    int readerRank = numericRank(reader);
    if (writerRank > 0 && readerRank > 0) {
      if (writerRank <= readerRank) return null;
      return schemaReason("avro-promotion:" + name);
    }
    if (isString(writer) && isString(reader)) return null;
    if (writer == reader) return null;
    return schemaReason("avro-promotion:" + name);
  }

  /**
   * Avro physical width. Tinyint and smallint are int32, same as int.
   * The scanner accepts int32 into int/bigint/float/double slots only, so
   * tinyint and smallint reader columns are rejected separately.
   */
  private static int numericRank(DataTypeRoot root) {
    switch (root) {
      case TINYINT:
      case SMALLINT:
      case INTEGER:
        return 1;
      case BIGINT:
        return 2;
      case FLOAT:
        return 3;
      case DOUBLE:
        return 4;
      default:
        return -1;
    }
  }

  private static boolean isString(DataTypeRoot root) {
    return root == DataTypeRoot.CHAR || root == DataTypeRoot.VARCHAR;
  }

  private static DataField findField(List<DataField> fields, String impalaName) {
    DataField match = null;
    for (DataField field : fields) {
      if (!field.name().equalsIgnoreCase(impalaName)) continue;
      if (match != null) return null;
      match = field;
    }
    return match;
  }

  private static Schema toAvro(Type impalaType, DataType paimonType, int[] recordSeq) {
    if (impalaType.isStructType() && paimonType instanceof RowType) {
      StructType struct = (StructType) impalaType;
      List<DataField> paimonFields = ((RowType) paimonType).getFields();
      List<StructField> impalaFields = struct.getFields();
      if (impalaFields.size() != paimonFields.size()) {
        throw new UnsupportedOperationException("avro nested field count");
      }
      List<Schema.Field> fields = new ArrayList<>();
      for (int i = 0; i < impalaFields.size(); ++i) {
        Schema child = toAvro(
            impalaFields.get(i).getType(), paimonFields.get(i).type(), recordSeq);
        fields.add(new Schema.Field(paimonFields.get(i).name(), child,
            impalaFields.get(i).getComment(), Schema.NULL_VALUE));
      }
      Schema record = Schema.createRecord(
          "record_" + recordSeq[0], null, null, false);
      recordSeq[0]++;
      record.setFields(fields);
      return nullable(record);
    }
    if (impalaType.isArrayType() && paimonType instanceof ArrayType) {
      Schema element = toAvro(
          ((org.apache.impala.catalog.ArrayType) impalaType).getItemType(),
          ((ArrayType) paimonType).getElementType(), recordSeq);
      return nullable(Schema.createArray(element));
    }
    if (impalaType.isMapType() && paimonType instanceof MapType) {
      Schema value = toAvro(
          ((org.apache.impala.catalog.MapType) impalaType).getValueType(),
          ((MapType) paimonType).getValueType(), recordSeq);
      return nullable(Schema.createMap(value));
    }
    return AvroSchemaConverter.avroSchemaForColumn(impalaType);
  }

  private static Schema nullable(Schema schema) {
    if (schema.getType() == Schema.Type.UNION) return schema;
    List<Schema> union = new ArrayList<>();
    union.add(Schema.create(Schema.Type.NULL));
    union.add(schema);
    return Schema.createUnion(union);
  }

  private static String schemaReason(String detail) {
    return UNSUPPORTED_FILE_SCHEMA + ":" + detail;
  }

  private static String typeReason(String detail) {
    return UNSUPPORTED_PHYSICAL_TYPE + ":" + detail;
  }
}

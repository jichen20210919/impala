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
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
 * implied.  See the License for the specific language governing
 * permissions and limitations under the License.
 */

package org.apache.impala.catalog.paimon;

import com.google.common.collect.Lists;

import org.apache.impala.catalog.Type;
import org.apache.paimon.table.SpecialFields;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

/**
 * Request-scoped marker so NATIVE_MOR plans expose Paimon PK-file system columns
 * ({@code _sequence_number}, {@code _value_kind}) on the synthetic HDFS descriptor
 * and tuple. Names are lowercase Impala identifiers; Parquet resolution uses
 * {@link SpecialFields} field ids. Catalog tables are shared across queries;
 * enable/clear are thread-local.
 */
public final class PaimonMorSystemColumns {
  public static final String SEQUENCE_NUMBER_COL = "_sequence_number";
  public static final String VALUE_KIND_COL = "_value_kind";

  private static final ThreadLocal<Set<FePaimonTable>> ENABLED =
      ThreadLocal.withInitial(
          () -> Collections.newSetFromMap(new IdentityHashMap<>()));

  private PaimonMorSystemColumns() {}

  public static void enable(FePaimonTable table) {
    if (table != null) ENABLED.get().add(table);
  }

  public static boolean isEnabled(FePaimonTable table) {
    return table != null && ENABLED.get().contains(table);
  }

  public static void clear() { ENABLED.remove(); }

  /**
   * System columns appended after the table's user columns. Positions start at
   * {@code firstPosition}.
   */
  public static List<PaimonColumn> create(int firstPosition) {
    List<PaimonColumn> cols = Lists.newArrayListWithCapacity(2);
    cols.add(new PaimonColumn(SEQUENCE_NUMBER_COL, Type.BIGINT, /* comment */ "",
        firstPosition, SpecialFields.SEQUENCE_NUMBER.id(), /* isNullable */ false));
    cols.add(new PaimonColumn(VALUE_KIND_COL, Type.TINYINT, /* comment */ "",
        firstPosition + 1, SpecialFields.VALUE_KIND.id(), /* isNullable */ false));
    return cols;
  }
}

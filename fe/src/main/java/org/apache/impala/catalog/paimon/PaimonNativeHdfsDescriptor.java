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

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Request-scoped marker for a future NATIVE_HDFS plan. Catalog
 * {@link FePaimonTable} instances are shared across queries, so a mutable field
 * on the table would leak into later plans. Planning enables a table on the
 * current thread; {@link #clear()} runs after descriptor serialization.
 * Forced NATIVE_HDFS planning enables the marker; AUTO does not.
 */
public final class PaimonNativeHdfsDescriptor {
  private static final ThreadLocal<Set<FePaimonTable>> ENABLED =
      ThreadLocal.withInitial(
          () -> Collections.newSetFromMap(new IdentityHashMap<>()));

  private PaimonNativeHdfsDescriptor() {}

  public static void enable(FePaimonTable table) {
    if (table != null) ENABLED.get().add(table);
  }

  /**
   * True when {@code table} or a {@link ForwardingFePaimonTable} base it wraps
   * was enabled on this thread.
   */
  public static boolean isEnabled(FePaimonTable table) {
    if (table == null) return false;
    Set<FePaimonTable> enabled = ENABLED.get();
    FePaimonTable current = table;
    while (current != null) {
      if (enabled.contains(current)) return true;
      if (current instanceof ForwardingFePaimonTable) {
        current = ((ForwardingFePaimonTable) current).getBase();
      } else {
        break;
      }
    }
    return false;
  }

  /** Drops all markers for the current thread. */
  public static void clear() { ENABLED.remove(); }
}

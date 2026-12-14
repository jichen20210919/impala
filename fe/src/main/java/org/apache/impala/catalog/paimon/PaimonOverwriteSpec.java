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

import com.google.common.collect.ImmutableMap;

import org.apache.impala.thrift.TPaimonTableSink;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/** Statement-local INSERT OVERWRITE scope for writers and catalog finalization. */
public final class PaimonOverwriteSpec {
  public enum Scope {
    INSERT,
    WHOLE_TABLE,
    STATIC_PARTITION,
    DYNAMIC_PARTITION
  }

  private final Scope scope_;
  private final Map<String, String> staticPartition_;

  private PaimonOverwriteSpec(Scope scope, Map<String, String> staticPartition) {
    scope_ = scope;
    staticPartition_ = staticPartition == null ? null
        : Collections.unmodifiableMap(new HashMap<>(staticPartition));
  }

  public static PaimonOverwriteSpec insert() {
    return new PaimonOverwriteSpec(Scope.INSERT, null);
  }

  /**
   * Mirrors {@link org.apache.impala.service.Frontend#getPaimonStaticOverwritePartition}.
   */
  public static PaimonOverwriteSpec fromFinalizeParams(boolean overwrite,
      Map<String, String> staticOverwritePartition) {
    if (!overwrite) return insert();
    if (staticOverwritePartition == null) {
      return new PaimonOverwriteSpec(Scope.DYNAMIC_PARTITION, null);
    }
    if (staticOverwritePartition.isEmpty()) {
      return new PaimonOverwriteSpec(Scope.WHOLE_TABLE, staticOverwritePartition);
    }
    return new PaimonOverwriteSpec(Scope.STATIC_PARTITION, staticOverwritePartition);
  }

  public static PaimonOverwriteSpec fromTableSink(TPaimonTableSink sink) {
    if (sink == null || !sink.isSetIs_overwrite() || !sink.isIs_overwrite()) {
      return insert();
    }
    if (sink.isSetDynamic_partition_overwrite() && sink.isDynamic_partition_overwrite()) {
      return new PaimonOverwriteSpec(Scope.DYNAMIC_PARTITION, null);
    }
    Map<String, String> staticPart = sink.isSetWriter_static_overwrite_partition()
        ? sink.getWriter_static_overwrite_partition()
        : Collections.emptyMap();
    if (staticPart.isEmpty()) {
      return new PaimonOverwriteSpec(Scope.WHOLE_TABLE, staticPart);
    }
    return new PaimonOverwriteSpec(Scope.STATIC_PARTITION, staticPart);
  }

  public Scope getScope() { return scope_; }

  public boolean isOverwrite() { return scope_ != Scope.INSERT; }

  public Map<String, String> getStaticPartition() { return staticPartition_; }

  public void applyToTableSink(TPaimonTableSink sink) {
    if (!isOverwrite()) return;
    sink.setIs_overwrite(true);
    switch (scope_) {
      case WHOLE_TABLE:
        sink.setDynamic_partition_overwrite(false);
        sink.setWriter_static_overwrite_partition(ImmutableMap.of());
        break;
      case STATIC_PARTITION:
        sink.setDynamic_partition_overwrite(false);
        sink.setWriter_static_overwrite_partition(
            new HashMap<>(getStaticPartition()));
        break;
      case DYNAMIC_PARTITION:
        sink.setDynamic_partition_overwrite(true);
        sink.unsetWriter_static_overwrite_partition();
        break;
      default:
        break;
    }
  }
}
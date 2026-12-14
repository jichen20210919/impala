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

/**
 * Cross-partition KEY_DYNAMIC statement semantics (plan 20). Drives assigner bootstrap
 * and future scoped overwrite conflict detection.
 */
public enum PaimonCrossPartitionStatementMode {
  UPSERT_INSERT,
  OVERWRITE_WHOLE_TABLE,
  OVERWRITE_SCOPED;

  public static PaimonCrossPartitionStatementMode fromOverwriteSpec(
      PaimonOverwriteSpec spec) {
    if (spec == null || !spec.isOverwrite()) return UPSERT_INSERT;
    if (spec.getScope() == PaimonOverwriteSpec.Scope.WHOLE_TABLE) {
      return OVERWRITE_WHOLE_TABLE;
    }
    return OVERWRITE_SCOPED;
  }
}
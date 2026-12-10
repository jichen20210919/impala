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

package org.apache.impala.planner.paimon;

import java.util.List;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Path;
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.catalog.ColumnStats;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.VirtualColumn;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.planner.SingleNodePlanner;
import org.apache.impala.thrift.TVirtualColumnType;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

/**
 * Hidden {@code INPUT__FILE__NAME} and {@code FILE__POSITION} slots for a
 * NATIVE_HDFS scan. Parquet, ORC, and full-file Avro scanners fill
 * file-global physical positions. This class does not select a
 * deletion-vector node.
 */
public final class PaimonFilePositionSlots {
  private PaimonFilePositionSlots() {}

  /**
   * True when analysis already registered a file-name or file-position slot
   * on {@code desc}.
   */
  public static boolean referencesFilePosition(TupleDescriptor desc) {
    if (desc == null) return false;
    for (SlotDescriptor slot : desc.getSlots()) {
      if (!slot.isVirtualColumn()) continue;
      TVirtualColumnType type = slot.getVirtualColumnType();
      if (type == TVirtualColumnType.INPUT_FILE_NAME
          || type == TVirtualColumnType.FILE_POSITION) {
        return true;
      }
    }
    return false;
  }

  /**
   * Materializes both hidden slots when the query already references either
   * one. Slots the query did not name stay out of the output list.
   */
  public static void materializeIfReferenced(Analyzer analyzer, TableRef tblRef)
      throws AnalysisException {
    if (!referencesFilePosition(tblRef.getDesc())) return;
    addHiddenSlots(analyzer, tblRef);
  }

  /**
   * Adds {@code INPUT__FILE__NAME} and {@code FILE__POSITION} to the data
   * scan tuple. Call this before the scan node's {@code init} so the slots
   * are part of the tuple layout.
   *
   * @return true when {@code INPUT__FILE__NAME} was not registered yet, so
   *     the planner materialized it only as execution metadata
   */
  public static boolean addHiddenSlots(Analyzer analyzer, TableRef tblRef)
      throws AnalysisException {
    List<String> rawPath = Lists.newArrayList(
        tblRef.getUniqueAlias(), VirtualColumn.INPUT_FILE_NAME.getName());

    // Inside a semi-join the tuple must be visible so the path resolves.
    boolean isSemiJoined = analyzer.isSemiJoined(tblRef.getId());
    if (isSemiJoined) analyzer.setVisibleSemiJoinedTuple(tblRef.getId());

    Path resolvedPath;
    try {
      resolvedPath = analyzer.resolvePath(rawPath, Path.PathType.SLOT_REF);
    } catch (TableLoadingException e) {
      throw new IllegalStateException(e);
    }
    Preconditions.checkNotNull(resolvedPath, "resolvedPath is null");
    boolean filePathCreatedByPlanner = analyzer.getSlotDescriptor(resolvedPath) == null;
    SlotDescriptor fileNameSlotDesc =
        SingleNodePlanner.addSlotRefToDesc(analyzer, rawPath);
    ColumnStats nameStats = new ColumnStats(Type.STRING);
    nameStats.setNumNulls(0);
    fileNameSlotDesc.setStats(nameStats);

    rawPath = Lists.newArrayList(
        tblRef.getUniqueAlias(), VirtualColumn.FILE_POSITION.getName());
    SlotDescriptor filePosSlotDesc =
        SingleNodePlanner.addSlotRefToDesc(analyzer, rawPath);
    ColumnStats posStats = new ColumnStats(Type.BIGINT);
    posStats.setNumNulls(0);
    filePosSlotDesc.setStats(posStats);

    if (isSemiJoined) analyzer.setVisibleSemiJoinedTuple(null);
    return filePathCreatedByPlanner;
  }
}

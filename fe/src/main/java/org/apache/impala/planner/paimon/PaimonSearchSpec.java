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

package org.apache.impala.planner.paimon;

import com.google.common.base.Preconditions;

import java.util.Collections;
import java.util.Map;

/**
 * Parameters for a Paimon vector or full-text search table-valued function.
 * Planning runs the corresponding Paimon search builder and produces scored
 * {@link org.apache.paimon.globalindex.IndexedSplit}s for the JNI scanner.
 */
public class PaimonSearchSpec {
  public enum Kind { VECTOR, FULLTEXT }

  public static final String SEARCH_SCORE_COLUMN = "__paimon_search_score";
  /** Sentinel field id; not present in the Paimon table schema. */
  public static final int SEARCH_SCORE_FIELD_ID = -999;
  public static final String OPT_VECTOR_COLUMN = "vector_column";
  public static final String OPT_QUERY_COLUMN = "query_column";

  private final Kind kind_;
  private final float[] queryVector_;
  private final String queryText_;
  private final int topK_;
  private final Map<String, String> options_;

  private PaimonSearchSpec(Kind kind, float[] queryVector, String queryText, int topK,
      Map<String, String> options) {
    Preconditions.checkNotNull(kind);
    Preconditions.checkArgument(topK > 0, "top_k must be positive");
    kind_ = kind;
    queryVector_ = queryVector;
    queryText_ = queryText;
    topK_ = topK;
    options_ = options == null ? Collections.emptyMap() : options;
  }

  public static PaimonSearchSpec vector(float[] queryVector, int topK,
      Map<String, String> options) {
    Preconditions.checkNotNull(queryVector);
    Preconditions.checkArgument(queryVector.length > 0, "query_vector must be non-empty");
    return new PaimonSearchSpec(Kind.VECTOR, queryVector, null, topK, options);
  }

  public static PaimonSearchSpec fulltext(String queryText, int topK,
      Map<String, String> options) {
    Preconditions.checkNotNull(queryText);
    return new PaimonSearchSpec(Kind.FULLTEXT, null, queryText, topK, options);
  }

  public Kind getKind() { return kind_; }
  public float[] getQueryVector() { return queryVector_; }
  public String getQueryText() { return queryText_; }
  public int getTopK() { return topK_; }
  public Map<String, String> getOptions() { return options_; }

  public String getVectorColumn() { return options_.get(OPT_VECTOR_COLUMN); }
  public String getQueryColumn() { return options_.get(OPT_QUERY_COLUMN); }
}

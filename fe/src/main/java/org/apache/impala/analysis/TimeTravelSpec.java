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

package org.apache.impala.analysis;

import static org.apache.impala.analysis.ToSqlOptions.DEFAULT;

import org.apache.impala.catalog.Type;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.InternalException;
import org.apache.impala.util.ExprUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.base.Preconditions;

// Contains information from the 'FOR SYSTEM_TIME AS OF', or 'FOR SYSTEM_VERSION AS OF'
// clauses. Based on that information we can support time travel with table formats
// that support it, e.g. Iceberg.
// TODO(IMPALA-9773): Kudu
public class TimeTravelSpec extends StmtNode {
  private final static Logger LOG = LoggerFactory.getLogger(TimeTravelSpec.class);

  public enum Kind {
    TIME_AS_OF,
    VERSION_AS_OF,
    // 'FOR SYSTEM_VERSION BETWEEN <start> AND <end>': the changes made after the start
    // version (exclusive) up to the end version (inclusive). Only supported for Paimon.
    // Bounds may be snapshot ids or tag name string literals.
    VERSION_BETWEEN,
    // 'FOR SYSTEM_TIME BETWEEN <start> AND <end>': incremental changes between two
    // timestamps. Only supported for Paimon.
    TIME_BETWEEN
  }

  // Time travel can be time-based or version-based.
  private Kind kind_;

  // Expression used in the 'FOR SYSTEM_* AS OF' clause, or the start bound of a BETWEEN
  // clause.
  private Expr asOfExpr_;

  // End expression of a BETWEEN clause, null otherwise.
  private Expr endExpr_;

  // For Iceberg tables this is the snapshot id. Start version for VERSION_BETWEEN when
  // the bound is an integer. -1 when the bound is a tag name.
  private long asOfVersion_ = -1;

  // End version for VERSION_BETWEEN when the bound is an integer.
  private long endVersion_ = -1;

  // Tag name for VERSION_AS_OF or start tag for VERSION_BETWEEN; null when unused.
  private String asOfTag_;

  // End tag for VERSION_BETWEEN; null when unused.
  private String endTag_;

  // Iceberg uses millis, Kudu uses micros for time travel, so using micros here.
  // For TIME_BETWEEN this is the start timestamp.
  private long asOfMicros_ = -1;

  // End timestamp micros for TIME_BETWEEN.
  private long endMicros_ = -1;

  // A time string represents the asOfMicros_ for the query option TIMEZONE
  private String timeString_;

  // End time string for TIME_BETWEEN.
  private String endTimeString_;

  // Flag to show that analysis has been done
  private boolean analyzed_;

  public Kind getKind() { return kind_; }

  public long getAsOfVersion() { return asOfVersion_; }

  public String getAsOfTag() { return asOfTag_; }

  public String getEndTag() {
    Preconditions.checkState(kind_ == Kind.VERSION_BETWEEN);
    return endTag_;
  }

  public boolean hasTag() { return asOfTag_ != null; }

  public long getStartVersion() {
    Preconditions.checkState(kind_ == Kind.VERSION_BETWEEN);
    return asOfVersion_;
  }

  public long getEndVersion() {
    Preconditions.checkState(kind_ == Kind.VERSION_BETWEEN);
    return endVersion_;
  }

  public long getAsOfMillis() { return asOfMicros_ == -1 ? -1 : asOfMicros_ / 1000; }

  public long getAsOfMicros() { return asOfMicros_; }

  public long getEndMillis() { return endMicros_ == -1 ? -1 : endMicros_ / 1000; }

  public long getEndMicros() { return endMicros_; }

  public TimeTravelSpec(Kind kind, Expr asOfExpr) {
    Preconditions.checkNotNull(asOfExpr);
    Preconditions.checkArgument(
        kind == Kind.TIME_AS_OF || kind == Kind.VERSION_AS_OF);
    kind_ = kind;
    asOfExpr_ = asOfExpr;
  }

  // Creates a 'FOR SYSTEM_VERSION BETWEEN <startExpr> AND <endExpr>' spec.
  public TimeTravelSpec(Expr startExpr, Expr endExpr) {
    this(Kind.VERSION_BETWEEN, startExpr, endExpr);
  }

  // Creates a BETWEEN spec of the given kind (VERSION_BETWEEN or TIME_BETWEEN).
  public TimeTravelSpec(Kind kind, Expr startExpr, Expr endExpr) {
    Preconditions.checkNotNull(startExpr);
    Preconditions.checkNotNull(endExpr);
    Preconditions.checkArgument(
        kind == Kind.VERSION_BETWEEN || kind == Kind.TIME_BETWEEN);
    kind_ = kind;
    asOfExpr_ = startExpr;
    endExpr_ = endExpr;
  }

  protected TimeTravelSpec(TimeTravelSpec other) {
    kind_ = other.kind_;
    asOfExpr_ = other.asOfExpr_.clone();
    endExpr_ = other.endExpr_ != null ? other.endExpr_.clone() : null;
    asOfVersion_ = other.asOfVersion_;
    endVersion_ = other.endVersion_;
    asOfTag_ = other.asOfTag_;
    endTag_ = other.endTag_;
    asOfMicros_ = other.asOfMicros_;
    endMicros_ = other.endMicros_;
    timeString_ = other.timeString_;
    endTimeString_ = other.endTimeString_;
  }

  @Override
  public TimeTravelSpec clone() { return new TimeTravelSpec(this); }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    if (analyzed_) return;
    switch (kind_) {
      case TIME_AS_OF: analyzeTimeBased(analyzer); break;
      case VERSION_AS_OF: analyzeVersionBased(analyzer); break;
      case VERSION_BETWEEN: analyzeVersionRange(analyzer); break;
      case TIME_BETWEEN: analyzeTimeRange(analyzer); break;
    }
    analyzed_ = true;
  }

  private void analyzeTimeBased(Analyzer analyzer) throws AnalysisException {
    Preconditions.checkNotNull(asOfExpr_);
    analyzeTimestampExpr(analyzer, asOfExpr_, /*isEnd=*/false, "FOR SYSTEM_TIME AS OF");
  }

  private void analyzeVersionBased(Analyzer analyzer) throws AnalysisException {
    Preconditions.checkNotNull(asOfExpr_);
    asOfExpr_.analyze(analyzer);
    if (!(asOfExpr_ instanceof LiteralExpr)) {
      throw new AnalysisException(
          "FOR SYSTEM_VERSION AS OF <expression> must be an integer or string literal: "
          + toSql());
    }
    if (asOfExpr_.getType().isStringType()) {
      asOfTag_ = ((StringLiteral) asOfExpr_).getUnescapedValue();
      if (asOfTag_.isEmpty()) {
        throw new AnalysisException(
            "Invalid empty tag name has been given to SYSTEM_VERSION AS OF");
      }
      LOG.debug("FOR SYSTEM_VERSION AS OF tag: {}", asOfTag_);
      return;
    }
    if (!asOfExpr_.getType().isIntegerType()) {
      throw new AnalysisException(
          "FOR SYSTEM_VERSION AS OF <expression> must be an integer or string type but "
              + "is '" + asOfExpr_.getType() + "': " + asOfExpr_.toSql());
    }
    asOfVersion_ = asOfExpr_.evalToInteger(analyzer, "SYSTEM_VERSION AS OF");
    if (asOfVersion_ < 0) {
      throw new AnalysisException(
          "Invalid version number has been given to SYSTEM_VERSION AS OF: " +
          String.valueOf(asOfVersion_));
    }
    LOG.debug("FOR SYSTEM_VERSION AS OF version: " + String.valueOf(asOfVersion_));
  }

  private void analyzeVersionRange(Analyzer analyzer) throws AnalysisException {
    Preconditions.checkNotNull(endExpr_);
    VersionBound start = analyzeVersionOrTagBound(analyzer, asOfExpr_);
    VersionBound end = analyzeVersionOrTagBound(analyzer, endExpr_);
    asOfVersion_ = start.version;
    asOfTag_ = start.tag;
    endVersion_ = end.version;
    endTag_ = end.tag;
    if (asOfTag_ == null && endTag_ == null && asOfVersion_ >= endVersion_) {
      throw new AnalysisException(String.format(
          "The start version must be less than the end version in " +
          "FOR SYSTEM_VERSION BETWEEN: %d >= %d", asOfVersion_, endVersion_));
    }
    LOG.debug("FOR SYSTEM_VERSION BETWEEN: start={}/{}, end={}/{}",
        asOfVersion_, asOfTag_, endVersion_, endTag_);
  }

  private void analyzeTimeRange(Analyzer analyzer) throws AnalysisException {
    Preconditions.checkNotNull(endExpr_);
    analyzeTimestampExpr(
        analyzer, asOfExpr_, /*isEnd=*/false, "FOR SYSTEM_TIME BETWEEN");
    analyzeTimestampExpr(analyzer, endExpr_, /*isEnd=*/true, "FOR SYSTEM_TIME BETWEEN");
    if (asOfMicros_ >= endMicros_) {
      throw new AnalysisException(String.format(
          "The start time must be less than the end time in FOR SYSTEM_TIME BETWEEN: "
              + "%s >= %s",
          timeString_, endTimeString_));
    }
    LOG.debug("FOR SYSTEM_TIME BETWEEN: {}, {}", timeString_, endTimeString_);
  }

  private void analyzeTimestampExpr(Analyzer analyzer, Expr expr, boolean isEnd,
      String clause) throws AnalysisException {
    try {
      expr.analyze(analyzer);
    } catch (AnalysisException e) {
      if (e.getMessage().contains("Could not resolve column/field reference")) {
        throw new AnalysisException(
            clause + " <expression> must be a constant expression: " + toSql());
      }
      throw e;
    }
    if (!expr.isConstant()) {
      throw new AnalysisException(
          clause + " <expression> must be a constant expression: " + toSql());
    }
    if (expr.getType().isStringType()) {
      expr = CastExpr.createImplicit(Type.TIMESTAMP, expr);
      if (!isEnd) {
        asOfExpr_ = expr;
      } else {
        endExpr_ = expr;
      }
    }
    if (!expr.getType().isTimestamp()) {
      throw new AnalysisException(
          clause + " <expression> must be a timestamp type but is '" +
              expr.getType() + "': " + expr.toSql());
    }
    try {
      long micros = ExprUtil.localTimestampToUnixTimeMicros(analyzer, expr);
      String timeString = ExprUtil.localTimestampToString(analyzer, expr);
      if (!isEnd) {
        asOfMicros_ = micros;
        timeString_ = timeString;
      } else {
        endMicros_ = micros;
        endTimeString_ = timeString;
      }
    } catch (InternalException ie) {
      throw new AnalysisException(
          "Invalid TIMESTAMP expression: " + ie.getMessage(), ie);
    }
  }

  private static class VersionBound {
    final long version;
    final String tag;
    VersionBound(long version, String tag) {
      this.version = version;
      this.tag = tag;
    }
  }

  private VersionBound analyzeVersionOrTagBound(Analyzer analyzer, Expr expr)
      throws AnalysisException {
    expr.analyze(analyzer);
    if (!(expr instanceof LiteralExpr)) {
      throw new AnalysisException(
          "FOR SYSTEM_VERSION BETWEEN bounds must be integer or string literals: "
          + toSql());
    }
    if (expr.getType().isStringType()) {
      String tag = ((StringLiteral) expr).getUnescapedValue();
      if (tag.isEmpty()) {
        throw new AnalysisException(
            "Invalid empty tag name has been given to SYSTEM_VERSION BETWEEN");
      }
      return new VersionBound(-1, tag);
    }
    if (!expr.getType().isIntegerType()) {
      throw new AnalysisException(
          "FOR SYSTEM_VERSION BETWEEN bounds must be integer or string literals: "
          + toSql());
    }
    long version = expr.evalToInteger(analyzer, "SYSTEM_VERSION BETWEEN");
    if (version < 0) {
      throw new AnalysisException(
          "Invalid version number has been given to SYSTEM_VERSION BETWEEN: " +
          String.valueOf(version));
    }
    return new VersionBound(version, null);
  }

  public void reset() {
    asOfVersion_ = -1;
    endVersion_ = -1;
    asOfTag_ = null;
    endTag_ = null;
    asOfMicros_ = -1;
    endMicros_ = -1;
  }

  @Override
  public String toSql(ToSqlOptions options) {
    if (kind_ == Kind.VERSION_BETWEEN) {
      return String.format("FOR SYSTEM_VERSION BETWEEN %s AND %s", asOfExpr_.toSql(),
          endExpr_.toSql());
    }
    if (kind_ == Kind.TIME_BETWEEN) {
      return String.format("FOR SYSTEM_TIME BETWEEN %s AND %s", asOfExpr_.toSql(),
          endExpr_.toSql());
    }
    return String.format("FOR %s AS OF %s",
        kind_ == Kind.TIME_AS_OF ? "SYSTEM_TIME" : "SYSTEM_VERSION",
        asOfExpr_.toSql());
  }

  @Override
  public final String toSql() {
    return toSql(DEFAULT);
  }

  public String toTimeString() {
    Preconditions.checkState(
        Kind.TIME_AS_OF.equals(kind_) || Kind.TIME_BETWEEN.equals(kind_));
    return timeString_;
  }

  public String toEndTimeString() {
    Preconditions.checkState(Kind.TIME_BETWEEN.equals(kind_));
    return endTimeString_;
  }
}

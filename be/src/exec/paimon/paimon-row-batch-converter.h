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

#pragma once

#include <memory>
#include <string>
#include <vector>

#include "common/global-types.h"
#include "common/status.h"
#include "runtime/types.h"

namespace arrow {
class Array;
class DataType;
class MemoryPool;
}

namespace impala {

class ScalarExprEvaluator;
class TupleRow;

/// Converts rows of Impala row batches into Arrow arrays with the physical layout
/// that paimon-cpp expects for the Paimon fields of the target table:
/// - BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, FLOAT and DOUBLE map to the Arrow
///   types of the same width.
/// - STRING, VARCHAR and CHAR map to utf8, BINARY to binary.
/// - DECIMAL(p,s) maps to decimal128(p,s).
/// - DATE maps to date32.
/// - TIMESTAMP(p) maps to timestamp with the unit of 'p' (0: second, 3: milli,
///   6: micro, 9: nano). TIMESTAMP values are written as UTC wall-clock time, while
///   TIMESTAMP_LTZ values are converted from 'local_tz' to UTC.
///
/// Field values are produced by the output expr evaluators of the sink.
class PaimonRowBatchConverter {
 public:
  struct Field {
    std::string name;
    /// Index of the output expr evaluator that produces the value of the field.
    int expr_idx;
    /// Type of the output expr.
    ColumnType type;
    /// Precision of a TIMESTAMP or TIMESTAMP_LTZ field, -1 otherwise.
    int timestamp_precision = -1;
    bool is_timestamp_ltz = false;
  };

  PaimonRowBatchConverter(std::vector<Field> fields, const Timezone* local_tz);

  /// Validates the field types and computes their Arrow types. Must be called before
  /// any other method.
  Status Init();

  int num_fields() const { return fields_.size(); }
  const Field& field(int i) const { return fields_[i]; }
  const std::shared_ptr<arrow::DataType>& arrow_type(int i) const {
    return arrow_types_[i];
  }

  /// Returns the Arrow struct type of the fields 'field_idxs'.
  std::shared_ptr<arrow::DataType> StructType(const std::vector<int>& field_idxs) const;

  /// Builds a struct array with one child per field in 'field_idxs' from 'rows'.
  /// Values are produced by 'evals', indexed by Field::expr_idx. Buffers are allocated
  /// from 'pool'.
  Status Convert(const std::vector<ScalarExprEvaluator*>& evals,
      const std::vector<TupleRow*>& rows, const std::vector<int>& field_idxs,
      arrow::MemoryPool* pool, std::shared_ptr<arrow::Array>* out) const;

  /// Converts a single field. See Convert().
  Status ConvertField(int field_idx, ScalarExprEvaluator* eval,
      const std::vector<TupleRow*>& rows, arrow::MemoryPool* pool,
      std::shared_ptr<arrow::Array>* out) const;

 private:
  const std::vector<Field> fields_;
  const Timezone* local_tz_;
  std::vector<std::shared_ptr<arrow::DataType>> arrow_types_;
};

} // namespace impala

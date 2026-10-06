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
class ArrayBuilder;
class DataType;
class MemoryPool;
}

namespace impala {

class ScalarExprEvaluator;
class SlotDescriptor;
class Tuple;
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
/// - ARRAY maps to list, MAP to map (with non-nullable keys) and STRUCT to struct,
///   recursively.
///
/// Scalar field values are produced by the output expr evaluators of the sink. The
/// values of complex fields are read from the slots they reference, see
/// Field::slot_desc.
class PaimonRowBatchConverter {
 public:
  /// Paimon specific information about one node of a field type.
  struct TypeNodeInfo {
    /// Precision of a TIMESTAMP or TIMESTAMP_LTZ node, -1 otherwise.
    int timestamp_precision = -1;
    bool is_timestamp_ltz = false;
  };

  struct Field {
    std::string name;
    /// Index of the output expr evaluator that produces the value of the field.
    int expr_idx;
    /// Type of the output expr.
    ColumnType type;
    /// The nodes of 'type' in pre-order: an ARRAY node is followed by its item, a MAP
    /// node by its key and its value, a STRUCT node by its fields.
    std::vector<TypeNodeInfo> nodes;
    /// Slot referenced by the output expr of a complex field and the index of its
    /// tuple in the row. Complex values are read from the slot instead of the output
    /// expr. 'slot_desc' is null if the output expr is a NULL literal.
    const SlotDescriptor* slot_desc = nullptr;
    int tuple_idx = -1;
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
  /// Type tree of a field with the Paimon specific information of each node.
  struct Node {
    const ColumnType* type;
    TypeNodeInfo info;
    std::vector<Node> children;
  };

  /// Builds 'node' and its Arrow type for 'type', consuming 'field.nodes' from
  /// '*node_idx'.
  Status InitNode(const Field& field, const ColumnType& type, int* node_idx, Node* node,
      std::shared_ptr<arrow::DataType>* arrow_type) const;

  /// Appends 'value' to 'builder'. 'value' is null for NULL, otherwise it points to a
  /// scalar value or to the CollectionValue of an ARRAY or MAP held by 'slot_desc'.
  /// STRUCT values are appended by AppendSlot().
  Status AppendValue(const Field& field, const Node& node, const void* value,
      const SlotDescriptor* slot_desc, arrow::ArrayBuilder* builder) const;

  /// Appends the value of 'slot_desc' in 'tuple' to 'builder'. Struct fields are read
  /// from the same tuple.
  Status AppendSlot(const Field& field, const Node& node, const Tuple* tuple,
      const SlotDescriptor& slot_desc, arrow::ArrayBuilder* builder) const;

  /// Appends a scalar value, which must not be null.
  Status AppendScalar(const Field& field, const Node& node, const void* value,
      arrow::ArrayBuilder* builder) const;

  const std::vector<Field> fields_;
  const Timezone* local_tz_;
  std::vector<Node> nodes_;
  std::vector<std::shared_ptr<arrow::DataType>> arrow_types_;
};

} // namespace impala

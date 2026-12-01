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

#include <functional>
#include <limits>
#include <string>
#include <vector>

#include <arrow/api.h>
#include <arrow/util/bit_util.h>
#include <boost/scoped_ptr.hpp>

#include "exec/arrow-converter.h"
#include "gutil/strings/substitute.h"
#include "runtime/collection-value.h"
#include "runtime/date-value.h"
#include "runtime/decimal-value.inline.h"
#include "runtime/descriptors.h"
#include "runtime/mem-pool.h"
#include "runtime/mem-tracker.h"
#include "runtime/multi-precision.h"
#include "runtime/row-batch.h"
#include "runtime/smallable-string.h"
#include "runtime/string-value.h"
#include "runtime/test-env.h"
#include "runtime/timestamp-value.h"
#include "runtime/tuple.h"
#include "runtime/tuple-row.h"
#include "testutil/desc-tbl-builder.h"
#include "testutil/gtest-util.h"

#include "common/names.h"

using strings::Substitute;

#define EXPECT_ARROW_OK(expr)                                    \
  do {                                                           \
    arrow::Status _arrow_status = (expr);                        \
    EXPECT_TRUE(_arrow_status.ok()) << _arrow_status.ToString(); \
  } while (false)

namespace impala {

namespace {

constexpr int NUM_ROWS = 1024;
// In arrays with nulls, every NULL_PERIOD'th row is null.
constexpr int NULL_PERIOD = 7;
constexpr uint32_t PRIME = 479001599;
constexpr int64_t NANOS_PER_SECOND = 1000000000L;

// Valid DATE range: 0001-01-01 and 9999-12-31 in days since epoch.
constexpr int32_t MIN_DATE_DAYS = -719162;
constexpr int32_t MAX_DATE_DAYS = 2932896;
// Valid TIMESTAMP range: 1400-01-01 00:00:00 and 9999-12-31 23:59:59 in seconds since
// epoch.
constexpr int64_t MIN_TIMESTAMP_SECONDS = -17987443200L;
constexpr int64_t MAX_TIMESTAMP_SECONDS = 253402300799L;

// The value generators below return boundary values for the first few rows, and
// varied values derived from 'row_idx' otherwise. Row 0 is null in arrays with nulls.

bool GenBool(int row_idx) {
  return ((row_idx * PRIME) >> 7) & 1;
}

template <typename T>
T GenInt(int row_idx) {
  switch (row_idx) {
    case 1: return std::numeric_limits<T>::min();
    case 2: return std::numeric_limits<T>::max();
    case 3: return 0;
    default: return static_cast<T>(row_idx * PRIME);
  }
}

template <typename T>
T GenFloat(int row_idx) {
  switch (row_idx) {
    case 1: return std::numeric_limits<T>::lowest();
    case 2: return std::numeric_limits<T>::max();
    case 3: return std::numeric_limits<T>::infinity();
    case 4: return -std::numeric_limits<T>::infinity();
    case 5: return std::numeric_limits<T>::denorm_min();
    default: return static_cast<T>(row_idx - NUM_ROWS / 2) * static_cast<T>(1.37);
  }
}

int32_t GenDateDays(int row_idx) {
  switch (row_idx) {
    case 1: return MIN_DATE_DAYS;
    case 2: return MAX_DATE_DAYS;
    default: {
      uint32_t num_days = MAX_DATE_DAYS - MIN_DATE_DAYS + 1;
      return MIN_DATE_DAYS + static_cast<int32_t>((row_idx * PRIME) % num_days);
    }
  }
}

struct TimestampParts {
  int64_t seconds;
  int64_t nanos;
};

// Nanosecond timestamps only cover years 1677-2262, so the boundary values of the
// valid range are only generated if 'include_boundaries' is true.
TimestampParts GenTimestamp(int row_idx, bool include_boundaries) {
  if (include_boundaries && row_idx == 1) return {MIN_TIMESTAMP_SECONDS, 0};
  if (include_boundaries && row_idx == 2) {
    return {MAX_TIMESTAMP_SECONDS, NANOS_PER_SECOND - 1};
  }
  // Spans about +-256 years around the epoch.
  return {(row_idx - NUM_ROWS / 2) * (182L * 24 * 3600 + 12345),
      static_cast<int64_t>((row_idx * PRIME) % NANOS_PER_SECOND)};
}

// Builds the expected TimestampValue without Impala's unix time conversion functions.
TimestampValue ExpectedTimestamp(int64_t seconds, int64_t nanos) {
  int64_t days = seconds / (24 * 3600);
  int64_t seconds_of_day = seconds % (24 * 3600);
  if (seconds_of_day < 0) {
    seconds_of_day += 24 * 3600;
    --days;
  }
  return TimestampValue(
      boost::gregorian::date(1970, 1, 1) + boost::gregorian::date_duration(days),
      boost::posix_time::seconds(seconds_of_day) + boost::posix_time::nanoseconds(nanos));
}

// Unscaled decimal value with at most 'precision' digits.
int128_t GenDecimal(int row_idx, int precision) {
  int128_t limit = 1;
  for (int i = 0; i < precision; ++i) limit *= 10;
  int128_t max_value = limit - 1;
  switch (row_idx) {
    case 1: return max_value;
    case 2: return -max_value;
    case 3: return 0;
    case 4: return -1;
    case 5: return 128;
    case 6: return -129;
    default: {
      int128_t value = static_cast<int128_t>(row_idx * PRIME) * PRIME * PRIME % limit;
      return row_idx % 2 == 0 ? value : -value;
    }
  }
}

// Little-endian two's complement encoding of 'value' in 'width' bytes, like Arrow's
// Decimal128 and Decimal256.
std::string EncodeDecimal(int128_t value, int width) {
  std::string bytes(width, value < 0 ? '\xff' : '\x00');
  memcpy(bytes.data(), &value, sizeof(value));
  return bytes;
}

// Covers empty strings and both sides of the small string limit. Binary strings also
// contain zero and non-ASCII bytes.
std::string GenString(int row_idx, bool binary) {
  int len;
  switch (row_idx) {
    case 1: len = 0; break;
    case 2: len = SmallableString::SMALL_LIMIT; break;
    case 3: len = SmallableString::SMALL_LIMIT + 1; break;
    default: len = (row_idx * PRIME) % 40;
  }
  std::string result(len, ' ');
  for (int i = 0; i < len; ++i) {
    result[i] = binary ? static_cast<char>(row_idx * 31 + i)
                       : static_cast<char>('a' + (row_idx + i) % 26);
  }
  return result;
}

// An arrow array, the Impala type it is converted to and a function that checks the
// converted value of a non-null row. Complex types have no 'check_value', their values
// are checked through 'children'.
struct ColumnCase {
  std::string name;
  ColumnType type;
  std::shared_ptr<arrow::Array> array;
  std::function<void(int row_idx, const void* value)> check_value;
  bool nullable = true;
  // The item of a list, the key and value of a map, or the fields of a struct. Their
  // arrays are the unsliced child arrays of 'array'.
  std::vector<ColumnCase> children = {};
};

template <typename BuilderT, typename AppendFn>
std::shared_ptr<arrow::Array> BuildArray(
    BuilderT* builder, bool with_nulls, const AppendFn& append) {
  for (int row_idx = 0; row_idx < NUM_ROWS; ++row_idx) {
    if (with_nulls && row_idx % NULL_PERIOD == 0) {
      EXPECT_ARROW_OK(builder->AppendNull());
    } else {
      EXPECT_ARROW_OK(append(row_idx));
    }
  }
  std::shared_ptr<arrow::Array> array;
  EXPECT_ARROW_OK(builder->Finish(&array));
  return array;
}

ColumnCase MakeBoolCase(bool with_nulls) {
  arrow::BooleanBuilder builder;
  ColumnCase c{"boolean", ColumnType(TYPE_BOOLEAN),
      BuildArray(&builder, with_nulls, [&](int i) { return builder.Append(GenBool(i)); }),
      nullptr};
  // Arrow stores booleans as bits, Impala as bytes that must be exactly 0 or 1.
  c.check_value = [](int i, const void* value) {
    EXPECT_EQ(GenBool(i) ? 1 : 0, *static_cast<const uint8_t*>(value));
  };
  return c;
}

template <typename T, typename BuilderT>
ColumnCase MakeNumericCase(
    const std::string& name, PrimitiveType type, T (*gen)(int), bool with_nulls) {
  BuilderT builder;
  ColumnCase c{name, ColumnType(type),
      BuildArray(&builder, with_nulls, [&](int i) { return builder.Append(gen(i)); }),
      nullptr};
  c.check_value = [gen](int i, const void* value) {
    EXPECT_EQ(gen(i), *static_cast<const T*>(value));
  };
  return c;
}

ColumnCase MakeDateCase(bool with_nulls) {
  arrow::Date32Builder builder;
  ColumnCase c{"date", ColumnType(TYPE_DATE),
      BuildArray(&builder, with_nulls,
          [&](int i) { return builder.Append(GenDateDays(i)); }),
      nullptr};
  c.check_value = [](int i, const void* value) {
    const DateValue* date = static_cast<const DateValue*>(value);
    EXPECT_TRUE(date->IsValid());
    EXPECT_EQ(GenDateDays(i), date->Value());
  };
  return c;
}

ColumnCase MakeTimestampCase(
    arrow::TimeUnit::type unit, const std::string& timezone, bool with_nulls) {
  int64_t ticks_per_second;
  switch (unit) {
    case arrow::TimeUnit::SECOND: ticks_per_second = 1; break;
    case arrow::TimeUnit::MILLI: ticks_per_second = 1000; break;
    case arrow::TimeUnit::MICRO: ticks_per_second = 1000000; break;
    default: ticks_per_second = NANOS_PER_SECOND;
  }
  int64_t nanos_per_tick = NANOS_PER_SECOND / ticks_per_second;
  bool include_boundaries = unit != arrow::TimeUnit::NANO;

  std::shared_ptr<arrow::DataType> arrow_type = arrow::timestamp(unit, timezone);
  arrow::TimestampBuilder builder(arrow_type, arrow::default_memory_pool());
  ColumnCase c{arrow_type->ToString(), ColumnType(TYPE_TIMESTAMP),
      BuildArray(&builder, with_nulls,
          [&](int i) {
            TimestampParts ts = GenTimestamp(i, include_boundaries);
            return builder.Append(
                ts.seconds * ticks_per_second + ts.nanos / nanos_per_tick);
          }),
      nullptr};
  // The test RuntimeState uses UTC as local time zone, so arrays with a time zone are
  // expected to convert to the same values.
  c.check_value = [=](int i, const void* value) {
    TimestampParts ts = GenTimestamp(i, include_boundaries);
    TimestampValue expected =
        ExpectedTimestamp(ts.seconds, ts.nanos / nanos_per_tick * nanos_per_tick);
    EXPECT_EQ(expected, *static_cast<const TimestampValue*>(value));
  };
  return c;
}

// Converts 'arrow_type', a decimal128 or decimal256, to decimal('precision', 'scale').
// The values have at most the precision of 'arrow_type'.
template <typename DecimalT, typename BuilderT>
ColumnCase MakeDecimalCase(const std::shared_ptr<arrow::DataType>& arrow_type,
    int precision, int scale, bool with_nulls) {
  const auto& decimal_type = static_cast<const arrow::DecimalType&>(*arrow_type);
  int arrow_precision = decimal_type.precision();
  int width = decimal_type.byte_width();
  BuilderT builder(arrow_type);
  ColumnCase c{Substitute("$0 to decimal($1,$2)", arrow_type->ToString(), precision,
          scale),
      ColumnType::CreateDecimalType(precision, scale),
      BuildArray(&builder, with_nulls,
          [&](int i) {
            std::string bytes = EncodeDecimal(GenDecimal(i, arrow_precision), width);
            return builder.Append(reinterpret_cast<const uint8_t*>(bytes.data()));
          }),
      nullptr};
  c.check_value = [=](int i, const void* value) {
    DecimalT expected(GenDecimal(i, arrow_precision));
    EXPECT_EQ(expected.ToString(precision, scale),
        static_cast<const DecimalT*>(value)->ToString(precision, scale));
  };
  return c;
}

template <typename BuilderT>
ColumnCase MakeStringCase(
    const std::string& name, const ColumnType& type, bool binary, bool with_nulls) {
  BuilderT builder;
  ColumnCase c{name, type,
      BuildArray(&builder, with_nulls,
          [&](int i) { return builder.Append(GenString(i, binary)); }),
      nullptr};
  std::shared_ptr<arrow::Buffer> arrow_data =
      static_cast<const arrow::BinaryArray*>(c.array.get())->value_data();
  c.check_value = [=](int i, const void* value) {
    const StringValue* string_value = static_cast<const StringValue*>(value);
    EXPECT_EQ(GenString(i, binary),
        std::string(string_value->Ptr(), string_value->Len()));
    // The arrow buffers are released after conversion, so data must be copied.
    const uint8_t* ptr = reinterpret_cast<const uint8_t*>(string_value->Ptr());
    EXPECT_FALSE(string_value->Len() > 0 && ptr >= arrow_data->data()
        && ptr < arrow_data->data() + arrow_data->size());
  };
  return c;
}

// The generated strings are both shorter and longer than 'len'.
ColumnCase MakeCharCase(int len, bool with_nulls) {
  arrow::StringBuilder builder;
  ColumnCase c{Substitute("char($0)", len), ColumnType::CreateCharType(len),
      BuildArray(&builder, with_nulls,
          [&](int i) { return builder.Append(GenString(i, false)); }),
      nullptr};
  c.check_value = [=](int i, const void* value) {
    std::string expected = GenString(i, false);
    expected.resize(len, ' ');
    EXPECT_EQ(expected, std::string(static_cast<const char*>(value), len));
  };
  return c;
}

std::vector<ColumnCase> MakeAllTypeCases(bool with_nulls) {
  return {
      MakeBoolCase(with_nulls),
      MakeNumericCase<int8_t, arrow::Int8Builder>(
          "tinyint", TYPE_TINYINT, GenInt<int8_t>, with_nulls),
      MakeNumericCase<int16_t, arrow::Int16Builder>(
          "smallint", TYPE_SMALLINT, GenInt<int16_t>, with_nulls),
      MakeNumericCase<int32_t, arrow::Int32Builder>(
          "int", TYPE_INT, GenInt<int32_t>, with_nulls),
      MakeNumericCase<int64_t, arrow::Int64Builder>(
          "bigint", TYPE_BIGINT, GenInt<int64_t>, with_nulls),
      MakeNumericCase<float, arrow::FloatBuilder>(
          "float", TYPE_FLOAT, GenFloat<float>, with_nulls),
      MakeNumericCase<double, arrow::DoubleBuilder>(
          "double", TYPE_DOUBLE, GenFloat<double>, with_nulls),
      MakeDateCase(with_nulls),
      MakeTimestampCase(arrow::TimeUnit::SECOND, "", with_nulls),
      MakeTimestampCase(arrow::TimeUnit::MILLI, "", with_nulls),
      MakeTimestampCase(arrow::TimeUnit::MICRO, "", with_nulls),
      MakeTimestampCase(arrow::TimeUnit::NANO, "", with_nulls),
      MakeTimestampCase(arrow::TimeUnit::MICRO, "UTC", with_nulls),
      MakeDecimalCase<Decimal4Value, arrow::Decimal128Builder>(
          arrow::decimal128(9, 2), 9, 2, with_nulls),
      MakeDecimalCase<Decimal8Value, arrow::Decimal128Builder>(
          arrow::decimal128(18, 4), 18, 4, with_nulls),
      MakeDecimalCase<Decimal16Value, arrow::Decimal128Builder>(
          arrow::decimal128(38, 10), 38, 10, with_nulls),
      MakeDecimalCase<Decimal4Value, arrow::Decimal256Builder>(
          arrow::decimal256(9, 2), 9, 2, with_nulls),
      MakeDecimalCase<Decimal8Value, arrow::Decimal256Builder>(
          arrow::decimal256(18, 4), 18, 4, with_nulls),
      MakeDecimalCase<Decimal16Value, arrow::Decimal256Builder>(
          arrow::decimal256(38, 10), 38, 10, with_nulls),
      // The arrow precision may be lower than the precision of the slot.
      MakeDecimalCase<Decimal4Value, arrow::Decimal128Builder>(
          arrow::decimal128(5, 2), 9, 2, with_nulls),
      MakeDecimalCase<Decimal16Value, arrow::Decimal256Builder>(
          arrow::decimal256(30, 10), 38, 10, with_nulls),
      MakeStringCase<arrow::StringBuilder>(
          "string", ColumnType(TYPE_STRING), false, with_nulls),
      MakeStringCase<arrow::StringBuilder>(
          "varchar(50)", ColumnType::CreateVarcharType(50), false, with_nulls),
      MakeStringCase<arrow::BinaryBuilder>(
          "binary", ColumnType::CreateBinaryType(), true, with_nulls),
      MakeCharCase(10, with_nulls),
  };
}

// Returns a case for rows [offset, offset + length) of 'c'.
ColumnCase SliceCase(const ColumnCase& c, int offset, int length) {
  ColumnCase slice = c;
  slice.array = c.array->Slice(offset, length);
  if (c.check_value) {
    slice.check_value = [check_value = c.check_value, offset](int i, const void* value) {
      check_value(i + offset, value);
    };
  }
  return slice;
}

std::shared_ptr<arrow::RecordBatch> MakeRecordBatch(
    const std::vector<std::shared_ptr<arrow::Array>>& arrays) {
  std::vector<std::shared_ptr<arrow::Field>> fields;
  fields.reserve(arrays.size());
  for (int i = 0; i < arrays.size(); ++i) {
    fields.push_back(arrow::field(Substitute("f$0", i), arrays[i]->type()));
  }
  return arrow::RecordBatch::Make(arrow::schema(fields), arrays[0]->length(), arrays);
}

// Returns the floor value of a / b. Assumes that b > 0.
int64_t FloorDiv(int64_t a, int64_t b) {
  DCHECK_GT(b, 0);
  int64_t result = a / b;
  if (a < 0 && a % b != 0) result--;
  return result;
}

// Impala -> Arrow converts timestamps to microseconds, truncating nanoseconds.
int64_t ToMicros(const arrow::TimestampArray& array, int row_idx) {
  int64_t value = array.Value(row_idx);
  switch (static_cast<const arrow::TimestampType&>(*array.type()).unit()) {
    case arrow::TimeUnit::SECOND: return value * 1000000;
    case arrow::TimeUnit::MILLI: return value * 1000;
    case arrow::TimeUnit::MICRO: return value;
    default: return FloorDiv(value, 1000);
  }
}

TimestampValue TimestampFromMicros(int64_t micros) {
  int64_t seconds = FloorDiv(micros, 1000000);
  return ExpectedTimestamp(seconds, (micros - seconds * 1000000) * 1000);
}

// Reads the low 128 bits of an Arrow Decimal128/Decimal256 value (little-endian).
int128_t ReadDecimalUnscaled(const arrow::Array& array, int64_t idx) {
  const auto& decimal_array = static_cast<const arrow::FixedSizeBinaryArray&>(array);
  const uint8_t* bytes = decimal_array.GetValue(idx);
  int128_t value = 0;
  memcpy(&value, bytes, sizeof(value));
  return value;
}

// The arrow type that Impala values of 'type' are converted to.
std::shared_ptr<arrow::DataType> ExpectedArrowType(const ColumnType& type) {
  switch (type.type) {
    case TYPE_BOOLEAN: return arrow::boolean();
    case TYPE_TINYINT: return arrow::int8();
    case TYPE_SMALLINT: return arrow::int16();
    case TYPE_INT: return arrow::int32();
    case TYPE_BIGINT: return arrow::int64();
    case TYPE_FLOAT: return arrow::float32();
    case TYPE_DOUBLE: return arrow::float64();
    case TYPE_DATE: return arrow::date32();
    case TYPE_TIMESTAMP: return arrow::timestamp(arrow::TimeUnit::MICRO);
    case TYPE_DECIMAL: return arrow::decimal128(type.precision, type.scale);
    case TYPE_CHAR:
    case TYPE_VARCHAR: return arrow::utf8();
    case TYPE_STRING: return type.IsBinaryType() ? arrow::binary() : arrow::utf8();
    case TYPE_ARRAY: return arrow::list(ExpectedArrowType(type.children[0]));
    case TYPE_MAP: return arrow::map(ExpectedArrowType(type.children[0]),
        ExpectedArrowType(type.children[1]));
    case TYPE_STRUCT: {
      std::vector<std::shared_ptr<arrow::Field>> fields;
      for (int i = 0; i < type.children.size(); ++i) {
        fields.push_back(
            arrow::field(Substitute("field$0", i), ExpectedArrowType(type.children[i])));
      }
      return arrow::struct_(fields);
    }
    default: {
      ADD_FAILURE() << "Unexpected type " << type.DebugString();
      return arrow::null();
    }
  }
}

// Checks value 'out_idx' of 'output', the result of converting the Impala values of
// 'input' to Arrow, against value 'in_idx' of 'input'. 'output' must have the type
// returned by ExpectedArrowType().
void CheckArrowValue(const ColumnType& type, const arrow::Array& input, int64_t in_idx,
    const arrow::Array& output, int64_t out_idx) {
  ASSERT_EQ(input.IsNull(in_idx), output.IsNull(out_idx));
  if (input.IsNull(in_idx)) return;
  switch (type.type) {
    case TYPE_CHAR: {
      // CHAR values keep their padding.
      std::string expected(static_cast<const arrow::StringArray&>(input).GetView(in_idx));
      expected.resize(type.len, ' ');
      EXPECT_EQ(
          expected, static_cast<const arrow::StringArray&>(output).GetView(out_idx));
      break;
    }
    case TYPE_TIMESTAMP:
      EXPECT_EQ(ToMicros(static_cast<const arrow::TimestampArray&>(input), in_idx),
          static_cast<const arrow::TimestampArray&>(output).Value(out_idx));
      break;
    case TYPE_DECIMAL: {
      // Input may be Decimal128 or Decimal256; Impala->Arrow always emits Decimal128.
      // Compare little-endian unscaled values (low 128 bits).
      int128_t expected = ReadDecimalUnscaled(input, in_idx);
      int128_t actual = ReadDecimalUnscaled(output, out_idx);
      EXPECT_TRUE(expected == actual)
          << "expected " << Decimal16Value(expected).ToString(38, 0) << ", actual "
          << Decimal16Value(actual).ToString(38, 0);
      break;
    }
    case TYPE_ARRAY:
    case TYPE_MAP: {
      // The items of a row may be at different offsets in the two arrays.
      const auto& in_list = static_cast<const arrow::ListArray&>(input);
      const auto& out_list = static_cast<const arrow::ListArray&>(output);
      int length = in_list.value_length(in_idx);
      ASSERT_EQ(length, out_list.value_length(out_idx));
      for (int item_idx = 0; item_idx < length; ++item_idx) {
        SCOPED_TRACE(Substitute("item $0", item_idx));
        int64_t in_item_idx = in_list.value_offset(in_idx) + item_idx;
        int64_t out_item_idx = out_list.value_offset(out_idx) + item_idx;
        if (type.type == TYPE_ARRAY) {
          CheckArrowValue(type.children[0], *in_list.values(), in_item_idx,
              *out_list.values(), out_item_idx);
        } else {
          const auto& in_map = static_cast<const arrow::MapArray&>(input);
          const auto& out_map = static_cast<const arrow::MapArray&>(output);
          CheckArrowValue(type.children[0], *in_map.keys(), in_item_idx,
              *out_map.keys(), out_item_idx);
          CheckArrowValue(type.children[1], *in_map.items(), in_item_idx,
              *out_map.items(), out_item_idx);
        }
      }
      break;
    }
    case TYPE_STRUCT: {
      const auto& in_struct = static_cast<const arrow::StructArray&>(input);
      const auto& out_struct = static_cast<const arrow::StructArray&>(output);
      for (int i = 0; i < type.children.size(); ++i) {
        SCOPED_TRACE(Substitute("field $0", i));
        CheckArrowValue(type.children[i], *in_struct.field(i), in_idx,
            *out_struct.field(i), out_idx);
      }
      break;
    }
    default: {
      EXPECT_TRUE(input.RangeEquals(in_idx, in_idx + 1, out_idx, output))
          << "expected: " << input.Slice(in_idx, 1)->ToString()
          << "\nactual: " << output.Slice(out_idx, 1)->ToString();
    }
  }
}

// Checks 'output', the result of converting the Impala values of 'c' to Arrow, against
// the arrow array of 'c' that the Impala values were created from.
void CheckArrowArray(const ColumnCase& c, const arrow::Array& output) {
  ASSERT_EQ(c.array->length(), output.length());
  EXPECT_ARROW_OK(output.ValidateFull());
  std::shared_ptr<arrow::DataType> expected_type = ExpectedArrowType(c.type);
  ASSERT_TRUE(output.type()->Equals(*expected_type))
      << "expected: " << expected_type->ToString()
      << "\nactual: " << output.type()->ToString();
  for (int row_idx = 0; row_idx < output.length(); ++row_idx) {
    SCOPED_TRACE(Substitute("row $0", row_idx));
    CheckArrowValue(c.type, *c.array, row_idx, output, row_idx);
  }
}

// Returns a case for converting 'output', the result of converting the Impala values of
// 'c' to Arrow, back to Impala.
ColumnCase RoundTripCase(const ColumnCase& c,
    const std::shared_ptr<arrow::Array>& output) {
  ColumnCase result = c;
  result.array = output;
  if (c.type.type == TYPE_TIMESTAMP) {
    std::shared_ptr<arrow::TimestampArray> input =
        std::static_pointer_cast<arrow::TimestampArray>(c.array);
    result.check_value = [input](int i, const void* value) {
      EXPECT_EQ(TimestampFromMicros(ToMicros(*input, i)),
          *static_cast<const TimestampValue*>(value));
    };
  }
  return result;
}

ColumnType MakeListType(const ColumnType& item_type) {
  ColumnType list_type;
  list_type.type = TYPE_ARRAY;
  list_type.children.push_back(item_type);
  return list_type;
}

ColumnType MakeMapType(const ColumnType& key_type, const ColumnType& value_type) {
  ColumnType map_type;
  map_type.type = TYPE_MAP;
  map_type.children.push_back(key_type);
  map_type.children.push_back(value_type);
  return map_type;
}

// struct<f0: field_types[0], f1: field_types[1], ...>
ColumnType MakeStructType(const std::vector<ColumnType>& field_types) {
  ColumnType struct_type;
  struct_type.type = TYPE_STRUCT;
  for (int i = 0; i < field_types.size(); ++i) {
    struct_type.children.push_back(field_types[i]);
    struct_type.field_names.push_back(Substitute("f$0", i));
    struct_type.field_ids.push_back(-1);
  }
  return struct_type;
}

// Complex arrays with nulls are null in every COMPLEX_NULL_PERIOD'th row. The null rows
// depend on the nesting depth, so nested structs are null in different rows than their
// parents, and null complex values have non-null children in the arrow arrays.
constexpr int COMPLEX_NULL_PERIOD = 5;

// 0 for scalar types.
int NestingDepth(const ColumnType& type) {
  int depth = 0;
  for (const ColumnType& child : type.children) {
    depth = std::max(depth, NestingDepth(child) + 1);
  }
  return depth;
}

std::shared_ptr<arrow::Buffer> MakeNullBitmap(const ColumnType& type, bool with_nulls) {
  if (!with_nulls) return nullptr;
  std::shared_ptr<arrow::Buffer> bitmap =
      arrow::AllocateEmptyBitmap(NUM_ROWS).ValueOrDie();
  int null_row = NestingDepth(type) % COMPLEX_NULL_PERIOD;
  for (int row_idx = 0; row_idx < NUM_ROWS; ++row_idx) {
    arrow::bit_util::SetBitTo(
        bitmap->mutable_data(), row_idx, row_idx % COMPLEX_NULL_PERIOD != null_row);
  }
  return bitmap;
}

// Offsets of NUM_ROWS lists of 0 to 3 items, which use at most 'num_items' items. Some
// null lists also have items in Arrow, they must be skipped.
std::shared_ptr<arrow::Buffer> MakeListOffsets(int64_t num_items) {
  constexpr int NUM_LENGTHS = 6;
  constexpr int LENGTHS[NUM_LENGTHS] = {0, 1, 3, 0, 2, 0};
  std::vector<int32_t> offsets(NUM_ROWS + 1, 0);
  for (int row_idx = 0; row_idx < NUM_ROWS; ++row_idx) {
    int64_t end = offsets[row_idx] + LENGTHS[row_idx % NUM_LENGTHS];
    offsets[row_idx + 1] = std::min(end, num_items);
  }
  return arrow::Buffer::FromVector(std::move(offsets));
}

// array<item>
ColumnCase MakeListCase(const ColumnCase& item, bool with_nulls) {
  ColumnType type = MakeListType(item.type);
  ColumnCase c{Substitute("array<$0>", item.name), type,
      std::make_shared<arrow::ListArray>(arrow::list(item.array->type()), NUM_ROWS,
          MakeListOffsets(item.array->length()), item.array,
          MakeNullBitmap(type, with_nulls)),
      nullptr};
  c.children = {item};
  return c;
}

// map<key, value>. Arrow does not allow null keys.
ColumnCase MakeMapCase(const ColumnCase& key, const ColumnCase& value, bool with_nulls) {
  DCHECK_EQ(0, key.array->null_count());
  DCHECK_EQ(key.array->length(), value.array->length());
  ColumnType type = MakeMapType(key.type, value.type);
  ColumnCase c{Substitute("map<$0,$1>", key.name, value.name), type,
      std::make_shared<arrow::MapArray>(
          arrow::map(key.array->type(), value.array->type()), NUM_ROWS,
          MakeListOffsets(key.array->length()), key.array, value.array,
          MakeNullBitmap(type, with_nulls)),
      nullptr};
  c.children = {key, value};
  return c;
}

// struct<f0: fields[0], f1: fields[1], ...>
ColumnCase MakeStructCase(const std::vector<ColumnCase>& fields, bool with_nulls) {
  std::vector<ColumnType> field_types;
  std::vector<std::shared_ptr<arrow::Array>> field_arrays;
  std::vector<std::string> field_names;
  std::string name;
  for (int i = 0; i < fields.size(); ++i) {
    field_types.push_back(fields[i].type);
    field_arrays.push_back(fields[i].array);
    field_names.push_back(Substitute("f$0", i));
    name += Substitute("$0f$1:$2", i == 0 ? "" : ",", i, fields[i].name);
  }
  ColumnType type = MakeStructType(field_types);
  ColumnCase c{Substitute("struct<$0>", name), type,
      arrow::StructArray::Make(
          field_arrays, field_names, MakeNullBitmap(type, with_nulls)).ValueOrDie(),
      nullptr};
  c.children = fields;
  return c;
}

ColumnCase MakeIntCase(bool with_nulls) {
  return MakeNumericCase<int32_t, arrow::Int32Builder>(
      "int", TYPE_INT, GenInt<int32_t>, with_nulls);
}

ColumnCase MakeUtf8Case(bool with_nulls) {
  return MakeStringCase<arrow::StringBuilder>(
      "string", ColumnType(TYPE_STRING), false, with_nulls);
}

// Lists, maps and structs of every scalar type, and complex types nested into each
// other. Map keys never have nulls.
std::vector<ColumnCase> MakeComplexTypeCases(bool with_nulls) {
  std::vector<ColumnCase> scalars = MakeAllTypeCases(with_nulls);
  std::vector<ColumnCase> keys = MakeAllTypeCases(false);
  ColumnCase int_case = MakeIntCase(with_nulls);
  ColumnCase int_key = MakeIntCase(false);
  ColumnCase string_case = MakeUtf8Case(with_nulls);
  ColumnCase string_key = MakeUtf8Case(false);

  std::vector<ColumnCase> cases;
  for (int i = 0; i < scalars.size(); ++i) {
    cases.push_back(MakeListCase(scalars[i], with_nulls));
    cases.push_back(MakeMapCase(keys[i], int_case, with_nulls));
    cases.push_back(MakeMapCase(int_key, scalars[i], with_nulls));
  }
  // The null indicators of the fields span several bytes.
  cases.push_back(MakeStructCase(scalars, with_nulls));

  ColumnCase int_list = MakeListCase(int_case, with_nulls);
  ColumnCase string_map = MakeMapCase(string_key, string_case, with_nulls);
  ColumnCase int_string_struct = MakeStructCase({int_case, string_case}, with_nulls);
  cases.push_back(MakeListCase(int_list, with_nulls));
  cases.push_back(MakeListCase(string_map, with_nulls));
  cases.push_back(MakeListCase(int_string_struct, with_nulls));
  cases.push_back(MakeMapCase(string_key, int_list, with_nulls));
  cases.push_back(MakeMapCase(int_key, string_map, with_nulls));
  cases.push_back(MakeMapCase(int_key, int_string_struct, with_nulls));
  cases.push_back(
      MakeStructCase({int_list, string_map, int_string_struct}, with_nulls));
  // struct<f0: int, f1: struct<f0: struct<f0: string>>>
  cases.push_back(MakeStructCase({int_case,
      MakeStructCase({MakeStructCase({string_case}, with_nulls)}, with_nulls)},
      with_nulls));
  // array<struct<f0: int, f1: array<map<string, struct<f0: int>>>>>
  ColumnCase inner_map = MakeMapCase(
      string_key, MakeStructCase({int_case}, with_nulls), with_nulls);
  cases.push_back(MakeListCase(
      MakeStructCase({int_case, MakeListCase(inner_map, with_nulls)}, with_nulls),
      with_nulls));
  return cases;
}

// Scalar and complex columns, alternating with and without nulls, so that struct fields
// share null indicator bytes with other slots, and structs are not at the start of the
// tuple.
std::vector<ColumnCase> MakeMixedCases() {
  std::vector<ColumnCase> scalar_cases[] = {
      MakeAllTypeCases(true), MakeAllTypeCases(false)};
  std::vector<ColumnCase> complex_cases[] = {
      MakeComplexTypeCases(true), MakeComplexTypeCases(false)};
  int num_scalars = scalar_cases[0].size();
  int num_complex = complex_cases[0].size();
  std::vector<ColumnCase> cases;
  for (int i = 0; i < std::max(num_scalars, num_complex); ++i) {
    if (i < num_scalars) cases.push_back(scalar_cases[i % 2][i]);
    if (i < num_complex) cases.push_back(complex_cases[i % 2][i]);
  }
  return cases;
}

// Impala reads struct fields through their own null indicators, so all fields of a
// null struct must be null.
void CheckFieldsNull(const Tuple* tuple, const SlotDescriptor* struct_slot_desc) {
  const TupleDescriptor* fields_desc = struct_slot_desc->children_tuple_descriptor();
  for (const SlotDescriptor* field : fields_desc->slots()) {
    EXPECT_TRUE(tuple->IsNull(field->null_indicator_offset())) << field->DebugString();
    if (field->type().IsStructType()) CheckFieldsNull(tuple, field);
  }
}

// Checks the slot of 'tuple' that row 'row_idx' of the array of 'c' was converted to.
void CheckSlot(const ColumnCase& c, int64_t row_idx, const Tuple* tuple,
    const SlotDescriptor* slot_desc) {
  bool is_null = c.array->IsNull(row_idx);
  ASSERT_EQ(is_null, tuple->IsNull(slot_desc->null_indicator_offset()));
  if (is_null) {
    if (c.type.IsStructType()) CheckFieldsNull(tuple, slot_desc);
    return;
  }
  const void* slot = tuple->GetSlot(slot_desc->tuple_offset());
  switch (c.type.type) {
    case TYPE_ARRAY:
    case TYPE_MAP: {
      // The children of a map are its keys and values.
      const auto& list = static_cast<const arrow::ListArray&>(*c.array);
      const CollectionValue* coll = static_cast<const CollectionValue*>(slot);
      ASSERT_EQ(list.value_length(row_idx), coll->num_tuples);
      const TupleDescriptor* item_desc = slot_desc->children_tuple_descriptor();
      ASSERT_EQ(c.children.size(), item_desc->slots().size());
      for (int item_idx = 0; item_idx < coll->num_tuples; ++item_idx) {
        SCOPED_TRACE(Substitute("item $0", item_idx));
        const Tuple* item_tuple = reinterpret_cast<const Tuple*>(
            coll->ptr + item_idx * item_desc->byte_size());
        for (int i = 0; i < c.children.size(); ++i) {
          CheckSlot(c.children[i], list.value_offset(row_idx) + item_idx, item_tuple,
              item_desc->slots()[i]);
        }
      }
      break;
    }
    case TYPE_STRUCT: {
      // The fields are in the same tuple. Their arrays are not sliced with the struct.
      const TupleDescriptor* fields_desc = slot_desc->children_tuple_descriptor();
      ASSERT_EQ(c.children.size(), fields_desc->slots().size());
      for (int i = 0; i < c.children.size(); ++i) {
        SCOPED_TRACE(Substitute("field $0", i));
        CheckSlot(c.children[i], c.array->offset() + row_idx, tuple,
            fields_desc->slots()[i]);
      }
      break;
    }
    default:
      c.check_value(row_idx, slot);
  }
}

} // namespace

class ArrowConverterTest : public testing::Test {
 protected:
  void SetUp() override {
    test_env_.reset(new TestEnv());
    ASSERT_OK(test_env_->Init());
    ASSERT_OK(test_env_->CreateQueryState(0, nullptr, &runtime_state_));
    mem_pool_.reset(new MemPool(&tracker_));
  }

  void TearDown() override {
    runtime_state_ = nullptr;
    test_env_.reset();
    pool_.Clear();
    mem_pool_->FreeAll();
  }

  TupleDescriptor* BuildTupleDesc(const vector<ColumnType>& slot_types,
      const vector<bool>& nullable = {}) {
    return BuildRowDesc(slot_types, nullable)->tuple_descriptors()[0];
  }

  RowDescriptor* BuildRowDesc(const vector<ColumnType>& slot_types,
      const vector<bool>& nullable = {}, bool nullable_tuple = false) {
    DescriptorTblBuilder tbl_builder(test_env_->exec_env()->frontend(), &pool_);
    TupleDescBuilder& tuple_builder = tbl_builder.DeclareTuple();
    for (int i = 0; i < slot_types.size(); ++i) {
      tuple_builder.AddSlot(slot_types[i], nullable.empty() || nullable[i]);
    }
    return pool_.Add(new RowDescriptor(*tbl_builder.Build(),
        vector<TTupleId>(1, 0), vector<bool>(1, nullable_tuple)));
  }

  // Converts the arrays of 'cases' into Impala tuples, and returns a row batch with a
  // row for each tuple. If 'null_tuples' is true, rows where the first array is null get
  // a null tuple. Returns nullptr on error.
  RowBatch* MakeRowBatch(const vector<ColumnCase>& cases, bool null_tuples = false) {
    vector<ColumnType> types;
    vector<bool> nullable;
    vector<std::shared_ptr<arrow::Array>> arrays;
    types.reserve(cases.size());
    nullable.reserve(cases.size());
    arrays.reserve(cases.size());
    for (const ColumnCase& c : cases) {
      types.push_back(c.type);
      nullable.push_back(c.nullable);
      arrays.push_back(c.array);
    }
    RowDescriptor* row_desc = BuildRowDesc(types, nullable, null_tuples);
    TupleDescriptor* tuple_desc = row_desc->tuple_descriptors()[0];
    int num_rows = arrays[0]->length();
    int tuple_size = tuple_desc->byte_size();
    uint8_t* tuple_mem = mem_pool_->Allocate(num_rows * tuple_size);
    ArrowToTupleConverter converter(tuple_desc);
    Status status = converter.Init(runtime_state_);
    if (status.ok()) {
      status = converter.Convert(*MakeRecordBatch(arrays), tuple_mem, mem_pool_.get());
    }
    if (!status.ok()) {
      ADD_FAILURE() << status.GetDetail();
      return nullptr;
    }

    RowBatch* batch =
        pool_.Add(new RowBatch(row_desc, std::max(num_rows, 1), &tracker_));
    for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
      int batch_row_idx = batch->AddRow();
      Tuple* tuple = null_tuples && arrays[0]->IsNull(row_idx) ?
          nullptr : reinterpret_cast<Tuple*>(tuple_mem + row_idx * tuple_size);
      batch->GetRow(batch_row_idx)->SetTuple(0, tuple);
      batch->CommitLastRow();
    }
    return batch;
  }

  // Converts the arrays of 'cases' into an Impala row batch, converts that into an arrow
  // record batch, checks the result, and checks converting the result back to Impala.
  void RowBatchToArrowAndCheck(
      const vector<ColumnCase>& cases, bool null_tuples = false) {
    RowBatch* row_batch = MakeRowBatch(cases, null_tuples);
    ASSERT_TRUE(row_batch != nullptr);
    std::shared_ptr<arrow::RecordBatch> record_batch;
    ASSERT_OK(ArrowConverter::ConvertRowBatchToArrowRecordBatch(
        row_batch, record_batch, mem_pool_.get()));
    ASSERT_TRUE(record_batch != nullptr);
    ASSERT_EQ(cases.size(), record_batch->num_columns());
    ASSERT_EQ(row_batch->num_rows(), record_batch->num_rows());

    vector<ColumnCase> round_trip_cases;
    round_trip_cases.reserve(cases.size());
    for (int col = 0; col < cases.size(); ++col) {
      SCOPED_TRACE(cases[col].name);
      const std::shared_ptr<arrow::Array>& output = record_batch->column(col);
      CheckArrowArray(cases[col], *output);
      // Converting malformed arrays back could crash.
      if (!output->ValidateFull().ok()) continue;
      if (cases[col].type.IsComplexType()) {
        CheckComplexRoundTrip(cases[col], output);
      } else {
        round_trip_cases.push_back(RoundTripCase(cases[col], output));
      }
    }
    if (!round_trip_cases.empty()) {
      ConvertAndCheckTuples(round_trip_cases, 0, record_batch->num_rows());
    }
  }

  // Converts 'output', the result of converting the Impala values of 'c' to Arrow, back
  // to Impala and to Arrow again, which must give the same array. The cases of the
  // children of 'c' cannot check the Impala values, because the items are at different
  // offsets in 'output'.
  void CheckComplexRoundTrip(
      const ColumnCase& c, const std::shared_ptr<arrow::Array>& output) {
    ColumnCase round_trip = c;
    round_trip.array = output;
    RowBatch* row_batch = MakeRowBatch({round_trip});
    ASSERT_TRUE(row_batch != nullptr);
    std::shared_ptr<arrow::RecordBatch> record_batch;
    ASSERT_OK(ArrowConverter::ConvertRowBatchToArrowRecordBatch(
        row_batch, record_batch, mem_pool_.get()));
    EXPECT_TRUE(record_batch->column(0)->Equals(*output))
        << "expected: " << output->ToString()
        << "\nactual: " << record_batch->column(0)->ToString();
  }

  // Converts the array of 'c' into Impala raw values, converts those into an arrow
  // array, checks the result, and checks converting the result back to Impala.
  void RawValuesToArrowAndCheck(const ColumnCase& c) {
    int num_rows = c.array->length();
    vector<void*> raw_values(num_rows);
    vector<uint8_t> value_buffer(num_rows * c.type.GetSlotSize());
    ASSERT_OK(ArrowConverter::ConvertArrowArrayToRawValues(c.array.get(),
        raw_values.data(), value_buffer.data(), c.type, mem_pool_.get(),
        runtime_state_));
    std::shared_ptr<arrow::Array> output;
    ASSERT_OK(ArrowConverter::ConvertRawValuesToArrowArray(
        const_cast<const void**>(raw_values.data()), num_rows, output, c.type,
        mem_pool_.get()));
    ASSERT_TRUE(output != nullptr);
    CheckArrowArray(c, *output);
    if (output->ValidateFull().ok()) ConvertAndCheckRawValues(RoundTripCase(c, output));
  }

  // Builds a tuple descriptor with a slot for each of 'cases'.
  TupleDescriptor* BuildTupleDesc(const vector<ColumnCase>& cases) {
    vector<ColumnType> types;
    vector<bool> nullable;
    types.reserve(cases.size());
    nullable.reserve(cases.size());
    for (const ColumnCase& c : cases) {
      types.push_back(c.type);
      nullable.push_back(c.nullable);
    }
    return BuildTupleDesc(types, nullable);
  }

  // Converts rows [start_row_idx, end_row_idx) of a record batch with a column for each
  // of 'cases' with a new converter, and checks every slot.
  void ConvertAndCheckTuples(
      const vector<ColumnCase>& cases, int start_row_idx, int end_row_idx) {
    TupleDescriptor* tuple_desc = BuildTupleDesc(cases);
    ArrowToTupleConverter converter(tuple_desc);
    ASSERT_OK(converter.Init(runtime_state_));
    ConvertAndCheckTuples(&converter, tuple_desc, cases, start_row_idx, end_row_idx);
  }

  // Same as above, but with 'converter' of 'tuple_desc'.
  void ConvertAndCheckTuples(ArrowToTupleConverter* converter,
      const TupleDescriptor* tuple_desc, const vector<ColumnCase>& cases,
      int start_row_idx, int end_row_idx) {
    vector<std::shared_ptr<arrow::Array>> arrays;
    arrays.reserve(cases.size());
    for (const ColumnCase& c : cases) arrays.push_back(c.array);
    std::shared_ptr<arrow::RecordBatch> record_batch = MakeRecordBatch(arrays);

    int tuple_size = tuple_desc->byte_size();
    int num_rows = end_row_idx - start_row_idx;
    uint8_t* tuple_mem = mem_pool_->Allocate(num_rows * tuple_size);
    // The conversion must initialize the null indicators.
    memset(tuple_mem, 0xff, num_rows * tuple_size);
    ASSERT_OK(converter->Convert(
        *record_batch, start_row_idx, end_row_idx, tuple_mem, mem_pool_.get()));

    for (int col = 0; col < cases.size(); ++col) {
      SCOPED_TRACE(cases[col].name);
      const SlotDescriptor* slot_desc = tuple_desc->slots()[col];
      for (int row_idx = start_row_idx; row_idx < end_row_idx; ++row_idx) {
        SCOPED_TRACE(Substitute("row $0", row_idx));
        const Tuple* tuple = reinterpret_cast<const Tuple*>(
            tuple_mem + (row_idx - start_row_idx) * tuple_size);
        CheckSlot(cases[col], row_idx, tuple, slot_desc);
      }
    }
  }

  // Converts the array of 'c' into raw values, and checks every value.
  void ConvertAndCheckRawValues(const ColumnCase& c) {
    int num_rows = c.array->length();
    vector<void*> raw_values(num_rows);
    vector<uint8_t> value_buffer(num_rows * c.type.GetSlotSize());
    ASSERT_OK(ArrowConverter::ConvertArrowArrayToRawValues(c.array.get(),
        raw_values.data(), value_buffer.data(), c.type, mem_pool_.get(),
        runtime_state_));

    for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
      SCOPED_TRACE(Substitute("row $0", row_idx));
      bool is_null = c.array->IsNull(row_idx);
      ASSERT_EQ(is_null, raw_values[row_idx] == nullptr);
      if (!is_null) c.check_value(row_idx, raw_values[row_idx]);
    }
  }

  // Converts 'array' into tuples with a single slot of 'type'. If not null,
  // 'slot_desc' and 'tuple_mem' are set to the slot and the converted tuples.
  Status ConvertToTuples(const std::shared_ptr<arrow::Array>& array,
      const ColumnType& type, bool nullable = true, RuntimeState* state = nullptr,
      const SlotDescriptor** slot_desc = nullptr, uint8_t** tuple_mem = nullptr) {
    TupleDescriptor* tuple_desc = BuildTupleDesc({type}, {nullable});
    std::shared_ptr<arrow::RecordBatch> record_batch = MakeRecordBatch({array});
    uint8_t* mem = mem_pool_->Allocate(array->length() * tuple_desc->byte_size());
    if (slot_desc != nullptr) *slot_desc = tuple_desc->slots()[0];
    if (tuple_mem != nullptr) *tuple_mem = mem;
    ArrowToTupleConverter converter(tuple_desc);
    RETURN_IF_ERROR(converter.Init(state != nullptr ? state : runtime_state_));
    return converter.Convert(*record_batch, mem, mem_pool_.get());
  }

  MemTracker tracker_;
  boost::scoped_ptr<TestEnv> test_env_;
  ObjectPool pool_;
  boost::scoped_ptr<MemPool> mem_pool_;
  RuntimeState* runtime_state_ = nullptr;
};

// Converts every supported type into tuples and raw values, with and without nulls.
// Arrays without nulls are also converted into non-nullable slots.
// Slices start at a non-byte-aligned offset to exercise arrow's bitmap offsets.
TEST_F(ArrowConverterTest, AllTypes) {
  constexpr int SLICE_OFFSET = 3;
  constexpr int SLICE_LENGTH = NUM_ROWS - 8;
  for (bool with_nulls : {true, false}) {
    SCOPED_TRACE(with_nulls ? "with nulls" : "without nulls");
    for (const ColumnCase& c : MakeAllTypeCases(with_nulls)) {
      SCOPED_TRACE(c.name);
      ConvertAndCheckTuples({c}, 0, NUM_ROWS);
      ConvertAndCheckRawValues(c);
      ColumnCase slice = SliceCase(c, SLICE_OFFSET, SLICE_LENGTH);
      ConvertAndCheckTuples({slice}, 0, SLICE_LENGTH);
      ConvertAndCheckRawValues(slice);
      if (!with_nulls) {
        ColumnCase non_nullable = c;
        non_nullable.nullable = false;
        ConvertAndCheckTuples({non_nullable}, 0, NUM_ROWS);
      }
    }
  }
}

TEST_F(ArrowConverterTest, NullsInNonNullableSlot) {
  for (const ColumnCase& c : MakeAllTypeCases(true)) {
    SCOPED_TRACE(c.name);
    Status status = ConvertToTuples(c.array, c.type, false);
    ASSERT_FALSE(status.ok());
    EXPECT_STR_CONTAINS(status.GetDetail(), "null values for a non-nullable slot");
  }
}

// Non-nullable test slots must have the same layout as in real queries: no null bits.
TEST_F(ArrowConverterTest, NonNullableSlotLayout) {
  TupleDescriptor* non_nullable = BuildTupleDesc(
      {ColumnType(TYPE_INT), ColumnType(TYPE_BIGINT)}, {false, false});
  EXPECT_EQ(0, non_nullable->num_null_bytes());
  EXPECT_EQ(12, non_nullable->byte_size());
  for (const SlotDescriptor* slot : non_nullable->slots()) {
    EXPECT_FALSE(slot->is_nullable());
  }

  vector<ColumnType> types(9, ColumnType(TYPE_INT));
  vector<bool> nullable(9, true);
  nullable[0] = false;
  TupleDescriptor* mixed = BuildTupleDesc(types, nullable);
  EXPECT_EQ(1, mixed->num_null_bytes());
  EXPECT_FALSE(mixed->slots()[0]->is_nullable());
  EXPECT_TRUE(mixed->slots()[1]->is_nullable());
}

// Converts all types into a single tuple, alternating columns with and without nulls,
// so null indicators of different slots share bytes.
TEST_F(ArrowConverterTest, AllTypesInOneTuple) {
  vector<ColumnCase> with_nulls = MakeAllTypeCases(true);
  vector<ColumnCase> without_nulls = MakeAllTypeCases(false);
  vector<ColumnCase> cases;
  cases.reserve(with_nulls.size());
  for (int i = 0; i < with_nulls.size(); ++i) {
    cases.push_back(i % 2 == 0 ? with_nulls[i] : without_nulls[i]);
  }
  ConvertAndCheckTuples(cases, 0, NUM_ROWS);
}

// Converting a range of rows writes the first row of the range to the beginning of the
// tuple memory.
TEST_F(ArrowConverterTest, RowRanges) {
  vector<ColumnCase> cases = MakeAllTypeCases(true);
  ConvertAndCheckTuples(cases, 100, 300);
  ConvertAndCheckTuples(cases, NUM_ROWS - 1, NUM_ROWS);
  ConvertAndCheckTuples(cases, 0, 0);
}

// One converter is reused for multiple record batches, like in a scan node.
TEST_F(ArrowConverterTest, ReuseConverter) {
  constexpr int SLICE_OFFSET = 3;
  constexpr int SLICE_LENGTH = NUM_ROWS - 8;
  vector<ColumnCase> with_nulls = MakeAllTypeCases(true);
  vector<ColumnCase> without_nulls = MakeAllTypeCases(false);
  vector<ColumnCase> slices;
  for (const ColumnCase& c : with_nulls) {
    slices.push_back(SliceCase(c, SLICE_OFFSET, SLICE_LENGTH));
  }

  TupleDescriptor* tuple_desc = BuildTupleDesc(with_nulls);
  ArrowToTupleConverter converter(tuple_desc);
  ASSERT_OK(converter.Init(runtime_state_));
  ConvertAndCheckTuples(&converter, tuple_desc, with_nulls, 0, NUM_ROWS);
  ConvertAndCheckTuples(&converter, tuple_desc, without_nulls, 100, 300);
  ConvertAndCheckTuples(&converter, tuple_desc, slices, 0, SLICE_LENGTH);
  ConvertAndCheckTuples(&converter, tuple_desc, with_nulls, NUM_ROWS - 1, NUM_ROWS);
}

// The time unit and time zone of timestamps are read from each record batch.
TEST_F(ArrowConverterTest, ReuseConverterWithDifferentTimestampTypes) {
  vector<ColumnCase> cases = {
      MakeTimestampCase(arrow::TimeUnit::MILLI, "", true),
      MakeTimestampCase(arrow::TimeUnit::NANO, "", true),
      MakeTimestampCase(arrow::TimeUnit::SECOND, "UTC", true),
      MakeTimestampCase(arrow::TimeUnit::MICRO, "", true),
  };
  TupleDescriptor* tuple_desc = BuildTupleDesc({cases[0]});
  ArrowToTupleConverter converter(tuple_desc);
  ASSERT_OK(converter.Init(runtime_state_));
  for (const ColumnCase& c : cases) {
    SCOPED_TRACE(c.name);
    ConvertAndCheckTuples(&converter, tuple_desc, {c}, 0, NUM_ROWS);
  }
}

// A failed conversion does not affect the conversion of the next record batch.
TEST_F(ArrowConverterTest, ReuseConverterAfterError) {
  vector<ColumnCase> cases = MakeAllTypeCases(true);
  ASSERT_EQ(TYPE_BOOLEAN, cases[0].type.type);
  TupleDescriptor* tuple_desc = BuildTupleDesc(cases);
  ArrowToTupleConverter converter(tuple_desc);
  ASSERT_OK(converter.Init(runtime_state_));

  // Only the first column matches, so the conversion fails at the second one.
  vector<std::shared_ptr<arrow::Array>> bool_arrays(cases.size(), cases[0].array);
  std::shared_ptr<arrow::RecordBatch> wrong_batch = MakeRecordBatch(bool_arrays);
  uint8_t* tuple_mem = mem_pool_->Allocate(NUM_ROWS * tuple_desc->byte_size());
  Status status = converter.Convert(*wrong_batch, tuple_mem, mem_pool_.get());
  ASSERT_FALSE(status.ok());
  EXPECT_STR_CONTAINS(status.GetDetail(), "Mismatching types");

  ConvertAndCheckTuples(&converter, tuple_desc, cases, 0, NUM_ROWS);
}

TEST_F(ArrowConverterTest, TypeMismatch) {
  arrow::BooleanBuilder bool_builder;
  std::shared_ptr<arrow::Array> bool_array = BuildArray(&bool_builder, true,
      [&](int i) { return bool_builder.Append(GenBool(i)); });
  arrow::Int8Builder int8_builder;
  std::shared_ptr<arrow::Array> int8_array = BuildArray(&int8_builder, true,
      [&](int i) { return int8_builder.Append(GenInt<int8_t>(i)); });

  for (const ColumnCase& c : MakeAllTypeCases(true)) {
    SCOPED_TRACE(c.name);
    const std::shared_ptr<arrow::Array>& wrong_array =
        c.type.type == TYPE_BOOLEAN ? int8_array : bool_array;
    Status status = ConvertToTuples(wrong_array, c.type);
    ASSERT_FALSE(status.ok());
    EXPECT_STR_CONTAINS(status.GetDetail(), "Mismatching types");
  }
}

TEST_F(ArrowConverterTest, ColumnCountMismatch) {
  vector<ColumnCase> cases = MakeAllTypeCases(true);
  std::shared_ptr<arrow::RecordBatch> record_batch =
      MakeRecordBatch({cases[0].array, cases[1].array});
  TupleDescriptor* tuple_desc = BuildTupleDesc({cases[0].type});
  uint8_t* tuple_mem = mem_pool_->Allocate(NUM_ROWS * tuple_desc->byte_size());
  ArrowToTupleConverter converter(tuple_desc);
  ASSERT_OK(converter.Init(runtime_state_));
  Status status = converter.Convert(*record_batch, tuple_mem, mem_pool_.get());
  ASSERT_FALSE(status.ok());
  EXPECT_STR_CONTAINS(status.GetDetail(), "has 2 columns, expected 1");
}

// Two-phase ConvertSlots: filter column first, then surviving-row ranges for the rest.
TEST_F(ArrowConverterTest, ConvertSlotsLateMaterialization) {
  ColumnCase filter_col = MakeIntCase(false);
  ColumnCase payload_col = MakeUtf8Case(false);
  vector<ColumnCase> cases = {filter_col, payload_col};
  TupleDescriptor* tuple_desc = BuildTupleDesc(cases);
  ArrowToTupleConverter converter(tuple_desc);
  ASSERT_OK(converter.Init(runtime_state_));

  std::shared_ptr<arrow::RecordBatch> record_batch =
      MakeRecordBatch({filter_col.array, payload_col.array});
  const int tuple_size = tuple_desc->byte_size();
  uint8_t* tuple_mem = mem_pool_->Allocate(NUM_ROWS * tuple_size);

  // Phase 1: only the filter slot, clearing tuples.
  ASSERT_OK(converter.ConvertSlots(*record_batch, 0, NUM_ROWS, tuple_mem,
      mem_pool_.get(), {0}, /*clear_tuples=*/true));
  for (int row_idx = 0; row_idx < NUM_ROWS; ++row_idx) {
    const Tuple* tuple =
        reinterpret_cast<const Tuple*>(tuple_mem + row_idx * tuple_size);
    CheckSlot(filter_col, row_idx, tuple, tuple_desc->slots()[0]);
  }

  // Phase 2: payload for two non-contiguous surviving ranges (rows 0-2 and 10-12).
  ASSERT_OK(converter.ConvertSlots(*record_batch, 0, 3, tuple_mem, mem_pool_.get(),
      {1}, /*clear_tuples=*/false));
  uint8_t* mid = tuple_mem + 10 * tuple_size;
  ASSERT_OK(converter.ConvertSlots(*record_batch, 10, 13, mid, mem_pool_.get(), {1},
      /*clear_tuples=*/false));

  for (int row_idx : {0, 1, 2, 10, 11, 12}) {
    SCOPED_TRACE(Substitute("row $0", row_idx));
    const Tuple* tuple =
        reinterpret_cast<const Tuple*>(tuple_mem + row_idx * tuple_size);
    CheckSlot(filter_col, row_idx, tuple, tuple_desc->slots()[0]);
    CheckSlot(payload_col, row_idx, tuple, tuple_desc->slots()[1]);
  }
}

// Complex types are only supported in tuples.
TEST_F(ArrowConverterTest, ComplexTypesNotSupported) {
  ColumnCase int_case = MakeIntCase(true);
  for (const ColumnCase& c : {MakeListCase(int_case, true),
           MakeMapCase(MakeIntCase(false), int_case, true),
           MakeStructCase({int_case}, true)}) {
    SCOPED_TRACE(c.name);
    vector<void*> raw_values(NUM_ROWS);
    vector<uint8_t> value_buffer(NUM_ROWS * c.type.GetSlotSize());
    Status status = ArrowConverter::ConvertArrowArrayToRawValues(c.array.get(),
        raw_values.data(), value_buffer.data(), c.type, mem_pool_.get(),
        runtime_state_);
    ASSERT_FALSE(status.ok());
    EXPECT_STR_CONTAINS(status.GetDetail(), "not supported for complex types");
  }
}

// Arrays whose rows 1 and 3 are valid in Arrow, but out of Impala's range.
struct InvalidValueCase {
  ColumnType type;
  std::shared_ptr<arrow::Array> array;
  std::string message;
};

std::vector<InvalidValueCase> MakeInvalidValueCases() {
  arrow::Date32Builder date_builder;
  for (int32_t days : {0, MIN_DATE_DAYS - 1, 0, MAX_DATE_DAYS + 1}) {
    EXPECT_ARROW_OK(date_builder.Append(days));
  }
  std::shared_ptr<arrow::Array> date_array;
  EXPECT_ARROW_OK(date_builder.Finish(&date_array));

  arrow::TimestampBuilder timestamp_builder(
      arrow::timestamp(arrow::TimeUnit::SECOND), arrow::default_memory_pool());
  for (int64_t seconds :
      {0L, MIN_TIMESTAMP_SECONDS - 1, 0L, MAX_TIMESTAMP_SECONDS + 1}) {
    EXPECT_ARROW_OK(timestamp_builder.Append(seconds));
  }
  std::shared_ptr<arrow::Array> timestamp_array;
  EXPECT_ARROW_OK(timestamp_builder.Finish(&timestamp_array));

  return {
      {ColumnType(TYPE_DATE), date_array, "out of range date"},
      {ColumnType(TYPE_TIMESTAMP), timestamp_array, "out of range timestamp"},
  };
}

// Like in the Parquet scanner, invalid values are converted to NULL with a warning.
TEST_F(ArrowConverterTest, InvalidValuesToNull) {
  for (const InvalidValueCase& c : MakeInvalidValueCases()) {
    SCOPED_TRACE(c.type.DebugString());
    const SlotDescriptor* slot_desc;
    uint8_t* tuple_mem;
    ASSERT_OK(ConvertToTuples(c.array, c.type, true, nullptr, &slot_desc, &tuple_mem));
    for (int row_idx = 0; row_idx < c.array->length(); ++row_idx) {
      const Tuple* tuple = reinterpret_cast<const Tuple*>(
          tuple_mem + row_idx * slot_desc->parent()->byte_size());
      EXPECT_EQ(row_idx % 2 == 1, tuple->IsNull(slot_desc->null_indicator_offset()))
          << "row " << row_idx;
    }

    vector<void*> raw_values(c.array->length());
    vector<uint8_t> value_buffer(c.array->length() * c.type.GetSlotSize());
    ASSERT_OK(ArrowConverter::ConvertArrowArrayToRawValues(c.array.get(),
        raw_values.data(), value_buffer.data(), c.type, mem_pool_.get(),
        runtime_state_));
    for (int row_idx = 0; row_idx < c.array->length(); ++row_idx) {
      EXPECT_EQ(row_idx % 2 == 1, raw_values[row_idx] == nullptr) << "row " << row_idx;
    }

    std::string error_log = runtime_state_->ErrorLog();
    EXPECT_STR_CONTAINS(error_log, Substitute("$0 in row 1.", c.message));
    EXPECT_STR_CONTAINS(error_log, Substitute("$0 in row 3.", c.message));
  }
}

TEST_F(ArrowConverterTest, InvalidValuesWithAbortOnError) {
  TQueryOptions query_options;
  query_options.__set_abort_on_error(true);
  RuntimeState* abort_on_error_state;
  ASSERT_OK(test_env_->CreateQueryState(1, &query_options, &abort_on_error_state));
  for (const InvalidValueCase& c : MakeInvalidValueCases()) {
    SCOPED_TRACE(c.type.DebugString());
    Status status = ConvertToTuples(c.array, c.type, true, abort_on_error_state);
    ASSERT_FALSE(status.ok());
    EXPECT_STR_CONTAINS(status.GetDetail(), Substitute("$0 in row 1.", c.message));
  }
}

// Unlike the Parquet scanner, which keeps invalid values in non-nullable slots, the
// conversion fails.
TEST_F(ArrowConverterTest, InvalidValuesInNonNullableSlot) {
  for (const InvalidValueCase& c : MakeInvalidValueCases()) {
    SCOPED_TRACE(c.type.DebugString());
    Status status = ConvertToTuples(c.array, c.type, false);
    ASSERT_FALSE(status.ok());
    EXPECT_STR_CONTAINS(status.GetDetail(), Substitute("$0 in row 1.", c.message));
    EXPECT_STR_CONTAINS(status.GetDetail(), "the slot is not nullable");
  }
}

// The arrow scale must be the scale of the slot, and the precision at most its precision.
TEST_F(ArrowConverterTest, DecimalTypeMismatch) {
  ColumnType type = ColumnType::CreateDecimalType(9, 2);
  vector<std::shared_ptr<arrow::DataType>> arrow_types = {arrow::decimal128(9, 3),
      arrow::decimal128(10, 2), arrow::decimal256(9, 1), arrow::decimal256(10, 2),
      arrow::binary(), arrow::fixed_size_binary(16), arrow::int32()};
  for (const std::shared_ptr<arrow::DataType>& arrow_type : arrow_types) {
    SCOPED_TRACE(arrow_type->ToString());
    std::shared_ptr<arrow::Array> array =
        arrow::MakeArrayOfNull(arrow_type, 4).ValueOrDie();
    Status status = ConvertToTuples(array, type);
    ASSERT_FALSE(status.ok());
    EXPECT_STR_CONTAINS(status.GetDetail(), "Mismatching types");
  }
}

TEST_F(ArrowConverterTest, StringMemLimitExceeded) {
  arrow::StringBuilder builder;
  for (int i = 0; i < 10; ++i) {
    EXPECT_ARROW_OK(builder.Append(std::string(100, 'x')));
  }
  std::shared_ptr<arrow::Array> array;
  ASSERT_TRUE(builder.Finish(&array).ok());

  MemTracker limited_tracker(100);
  MemPool limited_pool(&limited_tracker);
  ColumnType type(TYPE_STRING);
  vector<void*> raw_values(array->length());
  vector<uint8_t> value_buffer(array->length() * type.GetSlotSize());
  Status status = ArrowConverter::ConvertArrowArrayToRawValues(array.get(),
      raw_values.data(), value_buffer.data(), type, &limited_pool, runtime_state_);
  EXPECT_TRUE(status.IsMemLimitExceeded()) << status.GetDetail();
  limited_pool.FreeAll();
}

// Exercises the bulk StringSlotWriter path used by ArrowToTupleConverter: mix of nulls,
// smallified short strings, long strings that share one MemPool allocation, and VARCHAR
// byte truncation.
TEST_F(ArrowConverterTest, StringBulkMaterialization) {
  arrow::StringBuilder builder;
  EXPECT_ARROW_OK(builder.AppendNull());
  EXPECT_ARROW_OK(builder.Append("hi")); // smallified
  EXPECT_ARROW_OK(builder.Append(std::string(64, 'a')));
  EXPECT_ARROW_OK(builder.Append(""));
  EXPECT_ARROW_OK(builder.Append(std::string(128, 'b')));
  EXPECT_ARROW_OK(builder.AppendNull());
  EXPECT_ARROW_OK(builder.Append(std::string(12, 'c'))); // just over SMALL_LIMIT
  std::shared_ptr<arrow::Array> array;
  ASSERT_TRUE(builder.Finish(&array).ok());

  ColumnCase string_case;
  string_case.name = "bulk_string";
  string_case.type = ColumnType(TYPE_STRING);
  string_case.nullable = true;
  string_case.array = array;
  string_case.check_value = [&](int row_idx, const void* slot) {
    const auto* str_array = static_cast<const arrow::StringArray*>(array.get());
    if (str_array->IsNull(row_idx)) return;
    std::string_view expected = str_array->Value(row_idx);
    const StringValue* sv = reinterpret_cast<const StringValue*>(slot);
    ASSERT_EQ(expected.size(), sv->Len());
    if (expected.size() > 0) {
      EXPECT_EQ(0, memcmp(expected.data(), sv->Ptr(), expected.size()));
    }
    EXPECT_EQ(expected.size() <= SmallableString::SMALL_LIMIT, sv->IsSmall());
  };
  ConvertAndCheckTuples({string_case}, 0, array->length());

  // Same values with no nulls exercise the non-nullable bulk specialization.
  arrow::StringBuilder non_null_builder;
  EXPECT_ARROW_OK(non_null_builder.Append("hi"));
  EXPECT_ARROW_OK(non_null_builder.Append(std::string(64, 'a')));
  EXPECT_ARROW_OK(non_null_builder.Append(""));
  EXPECT_ARROW_OK(non_null_builder.Append(std::string(128, 'b')));
  std::shared_ptr<arrow::Array> non_null_array;
  ASSERT_TRUE(non_null_builder.Finish(&non_null_array).ok());
  ColumnCase non_null_case = string_case;
  non_null_case.name = "bulk_string_nn";
  non_null_case.nullable = false;
  non_null_case.array = non_null_array;
  non_null_case.check_value = [&](int row_idx, const void* slot) {
    const auto* str_array = static_cast<const arrow::StringArray*>(non_null_array.get());
    std::string_view expected = str_array->Value(row_idx);
    const StringValue* sv = reinterpret_cast<const StringValue*>(slot);
    ASSERT_EQ(expected.size(), sv->Len());
    if (expected.size() > 0) {
      EXPECT_EQ(0, memcmp(expected.data(), sv->Ptr(), expected.size()));
    }
    EXPECT_EQ(expected.size() <= SmallableString::SMALL_LIMIT, sv->IsSmall());
  };
  ConvertAndCheckTuples({non_null_case}, 0, non_null_array->length());

  // VARCHAR truncation to 8 bytes for a long Arrow string (result is smallified).
  ColumnCase varchar_case = string_case;
  varchar_case.name = "bulk_varchar";
  varchar_case.type = ColumnType::CreateVarcharType(8);
  varchar_case.check_value = [&](int row_idx, const void* slot) {
    const auto* str_array = static_cast<const arrow::StringArray*>(array.get());
    if (str_array->IsNull(row_idx)) return;
    std::string_view expected = str_array->Value(row_idx);
    if (expected.size() > 8) expected = expected.substr(0, 8);
    const StringValue* sv = reinterpret_cast<const StringValue*>(slot);
    ASSERT_EQ(expected.size(), sv->Len());
    if (expected.size() > 0) {
      EXPECT_EQ(0, memcmp(expected.data(), sv->Ptr(), expected.size()));
    }
    EXPECT_TRUE(sv->IsSmall());
  };
  ConvertAndCheckTuples({varchar_case}, 0, array->length());
}

// Zero-copy long strings borrow Arrow buffers until MaterializeExternalStringSlots
// copies survivors into the MemPool. Filtered rows are never copied.
TEST_F(ArrowConverterTest, StringZeroCopyMaterializeSurvivors) {
  arrow::StringBuilder builder;
  EXPECT_ARROW_OK(builder.AppendNull());
  EXPECT_ARROW_OK(builder.Append("hi"));
  EXPECT_ARROW_OK(builder.Append(std::string(64, 'a')));
  EXPECT_ARROW_OK(builder.Append(std::string(128, 'b')));
  EXPECT_ARROW_OK(builder.Append(std::string(12, 'c')));
  std::shared_ptr<arrow::Array> array;
  ASSERT_TRUE(builder.Finish(&array).ok());
  const int num_rows = array->length();

  TupleDescriptor* tuple_desc = BuildTupleDesc({ColumnType(TYPE_STRING)}, {true});
  uint8_t* tuple_mem = mem_pool_->Allocate(num_rows * tuple_desc->byte_size());
  MemPool string_pool(&tracker_);

  ArrowToTupleConverter converter(tuple_desc);
  converter.set_zero_copy_strings(true);
  ASSERT_OK(converter.Init(runtime_state_));

  ASSERT_OK(converter.Convert(
      *MakeRecordBatch({array}), 0, num_rows, tuple_mem, &string_pool));
  // Zero-copy convert should not allocate long-string bytes into the pool.
  EXPECT_EQ(0, string_pool.total_allocated_bytes());

  const auto* str_array = static_cast<const arrow::StringArray*>(array.get());
  for (int i = 0; i < num_rows; ++i) {
    Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + i * tuple_desc->byte_size());
    if (str_array->IsNull(i)) {
      EXPECT_TRUE(tuple->IsNull(tuple_desc->slots()[0]->null_indicator_offset()));
      continue;
    }
    std::string_view expected = str_array->Value(i);
    StringValue* sv = reinterpret_cast<StringValue*>(
        tuple->GetSlot(tuple_desc->slots()[0]->tuple_offset()));
    ASSERT_EQ(expected.size(), sv->Len());
    EXPECT_EQ(0, memcmp(expected.data(), sv->Ptr(), expected.size()));
    EXPECT_EQ(expected.size() <= SmallableString::SMALL_LIMIT, sv->IsSmall());
    if (!sv->IsSmall()) {
      // Still points into the Arrow buffer.
      EXPECT_EQ(expected.data(), sv->Ptr());
    }
  }

  // Only rows 2 and 4 survive (both long).
  std::unique_ptr<bool[]> selected(new bool[num_rows]);
  selected[0] = false;
  selected[1] = false;
  selected[2] = true;
  selected[3] = false;
  selected[4] = true;
  ASSERT_OK(converter.MaterializeExternalStringSlots(
      tuple_mem, tuple_desc->byte_size(), 0, num_rows, selected.get(), &string_pool));
  EXPECT_EQ(64 + 12, string_pool.total_allocated_bytes());

  for (int i : {2, 4}) {
    Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + i * tuple_desc->byte_size());
    std::string_view expected = str_array->Value(i);
    StringValue* sv = reinterpret_cast<StringValue*>(
        tuple->GetSlot(tuple_desc->slots()[0]->tuple_offset()));
    ASSERT_EQ(expected.size(), sv->Len());
    EXPECT_EQ(0, memcmp(expected.data(), sv->Ptr(), expected.size()));
    EXPECT_NE(expected.data(), sv->Ptr());
  }
  // Filtered long row still points at Arrow (never copied).
  {
    Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + 3 * tuple_desc->byte_size());
    std::string_view expected = str_array->Value(3);
    StringValue* sv = reinterpret_cast<StringValue*>(
        tuple->GetSlot(tuple_desc->slots()[0]->tuple_offset()));
    EXPECT_EQ(expected.data(), sv->Ptr());
  }
  string_pool.FreeAll();
}

// Bulk allocation for the Convert() path must fail when the MemPool limit is too small
// for the combined long-string bytes.
TEST_F(ArrowConverterTest, StringBulkMemLimitExceeded) {
  arrow::StringBuilder builder;
  for (int i = 0; i < 10; ++i) {
    EXPECT_ARROW_OK(builder.Append(std::string(100, 'x')));
  }
  std::shared_ptr<arrow::Array> array;
  ASSERT_TRUE(builder.Finish(&array).ok());

  TupleDescriptor* tuple_desc = BuildTupleDesc({ColumnType(TYPE_STRING)}, {true});
  // Tuple memory comes from the unlimited fixture pool; only string bytes use the limit.
  uint8_t* tuple_mem = mem_pool_->Allocate(array->length() * tuple_desc->byte_size());
  MemTracker limited_tracker(100);
  MemPool limited_pool(&limited_tracker);
  ArrowToTupleConverter converter(tuple_desc);
  ASSERT_OK(converter.Init(runtime_state_));
  Status status =
      converter.Convert(*MakeRecordBatch({array}), tuple_mem, &limited_pool);
  EXPECT_TRUE(status.IsMemLimitExceeded()) << status.GetDetail();
  limited_pool.FreeAll();
}

// Exercises BaseSlotWriter's dense non-null path for bool/int/bigint, including a
// non-zero Arrow slice offset so raw_values() indexing is covered.
TEST_F(ArrowConverterTest, DensePrimitiveBatch) {
  for (bool nullable : {false, true}) {
    SCOPED_TRACE(nullable ? "nullable slots, no nulls" : "non-nullable slots");
    ColumnCase bool_case = MakeBoolCase(false);
    bool_case.nullable = nullable;
    ColumnCase int_case = MakeIntCase(false);
    int_case.nullable = nullable;
    arrow::Int64Builder i64_builder;
    for (int i = 0; i < NUM_ROWS; ++i) {
      EXPECT_ARROW_OK(i64_builder.Append(GenInt<int64_t>(i)));
    }
    std::shared_ptr<arrow::Array> i64_array;
    ASSERT_TRUE(i64_builder.Finish(&i64_array).ok());
    ColumnCase bigint_case;
    bigint_case.name = "bigint";
    bigint_case.type = ColumnType(TYPE_BIGINT);
    bigint_case.nullable = nullable;
    bigint_case.array = i64_array;
    bigint_case.check_value = [&](int row_idx, const void* slot) {
      EXPECT_EQ(GenInt<int64_t>(row_idx), *reinterpret_cast<const int64_t*>(slot));
    };

    ConvertAndCheckTuples({bool_case, int_case, bigint_case}, 0, NUM_ROWS);

    constexpr int SLICE_OFFSET = 3;
    constexpr int SLICE_LENGTH = 64;
    ConvertAndCheckTuples(
        {SliceCase(bool_case, SLICE_OFFSET, SLICE_LENGTH),
            SliceCase(int_case, SLICE_OFFSET, SLICE_LENGTH),
            SliceCase(bigint_case, SLICE_OFFSET, SLICE_LENGTH)},
        0, SLICE_LENGTH);
  }
}

// The Impala->Arrow tests below create Impala values by converting the arrow arrays of
// the cases above, and compare the result of converting them back to Arrow with the
// original arrays.

// Converts every supported type through row batches and raw values, with and without
// nulls, and also from non-nullable slots. Slices with lengths that are not multiples
// of 8 exercise the last byte of arrow's null bitmaps.
TEST_F(ArrowConverterTest, ToArrowAllTypes) {
  for (bool with_nulls : {true, false}) {
    SCOPED_TRACE(with_nulls ? "with nulls" : "without nulls");
    for (const ColumnCase& c : MakeAllTypeCases(with_nulls)) {
      SCOPED_TRACE(c.name);
      RowBatchToArrowAndCheck({c});
      RawValuesToArrowAndCheck(c);
      for (int length : {1, 13}) {
        SCOPED_TRACE(Substitute("slice of $0 rows", length));
        ColumnCase slice = SliceCase(c, 3, length);
        RowBatchToArrowAndCheck({slice});
        RawValuesToArrowAndCheck(slice);
      }
      if (!with_nulls) {
        ColumnCase non_nullable = c;
        non_nullable.nullable = false;
        RowBatchToArrowAndCheck({non_nullable});
      }
    }
  }
}

// Converts all types from a single tuple, alternating columns with and without nulls.
TEST_F(ArrowConverterTest, ToArrowAllTypesInOneTuple) {
  vector<ColumnCase> with_nulls = MakeAllTypeCases(true);
  vector<ColumnCase> without_nulls = MakeAllTypeCases(false);
  vector<ColumnCase> cases;
  cases.reserve(with_nulls.size());
  for (int i = 0; i < with_nulls.size(); ++i) {
    cases.push_back(i % 2 == 0 ? with_nulls[i] : without_nulls[i]);
  }
  RowBatchToArrowAndCheck(cases);
}

// A null tuple converts to null values in all columns. The null tuples are in the rows
// where all input arrays are null, so the expected output is the same.
TEST_F(ArrowConverterTest, ToArrowNullTuples) {
  RowBatchToArrowAndCheck(MakeAllTypeCases(true), true);
}

TEST_F(ArrowConverterTest, ToArrowEmptyBatch) {
  vector<ColumnCase> cases;
  for (const ColumnCase& c : MakeAllTypeCases(true)) cases.push_back(SliceCase(c, 0, 0));
  RowBatchToArrowAndCheck(cases);
  for (const ColumnCase& c : cases) {
    SCOPED_TRACE(c.name);
    RawValuesToArrowAndCheck(c);
  }
}

TEST_F(ArrowConverterTest, ToArrowComplexTypesNotSupported) {
  ColumnType int_type(TYPE_INT);
  for (const ColumnType& type : {MakeListType(int_type), MakeMapType(int_type, int_type),
           MakeStructType({int_type})}) {
    SCOPED_TRACE(type.DebugString());
    vector<const void*> raw_values(NUM_ROWS, nullptr);
    std::shared_ptr<arrow::Array> output;
    Status status = ArrowConverter::ConvertRawValuesToArrowArray(raw_values.data(),
        NUM_ROWS, output, type, mem_pool_.get());
    ASSERT_FALSE(status.ok());
    EXPECT_STR_CONTAINS(status.GetDetail(), "not supported for complex types");
  }
}

TEST_F(ArrowConverterTest, ToArrowMemLimitExceeded) {
  for (const ColumnCase& c : MakeAllTypeCases(true)) {
    SCOPED_TRACE(c.name);
    vector<void*> raw_values(NUM_ROWS);
    vector<uint8_t> value_buffer(NUM_ROWS * c.type.GetSlotSize());
    ASSERT_OK(ArrowConverter::ConvertArrowArrayToRawValues(c.array.get(),
        raw_values.data(), value_buffer.data(), c.type, mem_pool_.get(),
        runtime_state_));

    MemTracker limited_tracker(100);
    MemPool limited_pool(&limited_tracker);
    std::shared_ptr<arrow::Array> output;
    Status status = ArrowConverter::ConvertRawValuesToArrowArray(
        const_cast<const void**>(raw_values.data()), NUM_ROWS, output, c.type,
        &limited_pool);
    EXPECT_TRUE(status.IsMemLimitExceeded()) << status.GetDetail();
    limited_pool.FreeAll();
  }
}

TEST_F(ArrowConverterTest, ToArrowNullValuesAreZeroed) {
  // A cleared MemPool reuses its chunks, so new allocations contain the old bytes.
  const int dirty_size = 1024 * 1024;
  MemPool output_pool(&tracker_);
  for (const ColumnCase& c : MakeAllTypeCases(true)) {
    SCOPED_TRACE(c.name);
    vector<void*> raw_values(NUM_ROWS);
    vector<uint8_t> value_buffer(NUM_ROWS * c.type.GetSlotSize());
    ASSERT_OK(ArrowConverter::ConvertArrowArrayToRawValues(c.array.get(),
        raw_values.data(), value_buffer.data(), c.type, mem_pool_.get(),
        runtime_state_));

    output_pool.Clear();
    memset(output_pool.Allocate(dirty_size), 0xff, dirty_size);
    output_pool.Clear();
    std::shared_ptr<arrow::Array> output;
    ASSERT_OK(ArrowConverter::ConvertRawValuesToArrowArray(
        const_cast<const void**>(raw_values.data()), NUM_ROWS, output, c.type,
        &output_pool));

    const auto* type = dynamic_cast<const arrow::FixedWidthType*>(output->type().get());
    if (type == nullptr || type->bit_width() % 8 != 0) continue;
    int byte_width = type->bit_width() / 8;
    const uint8_t* values = output->data()->buffers[1]->data();
    for (int row_idx = 0; row_idx < NUM_ROWS; ++row_idx) {
      if (!output->IsNull(row_idx)) continue;
      for (int i = 0; i < byte_width; ++i) {
        ASSERT_EQ(0, values[row_idx * byte_width + i]) << "row " << row_idx;
      }
    }
  }
  output_pool.FreeAll();
}

TEST_F(ArrowConverterTest, ToArrowMultipleTuplesNotSupported) {
  DescriptorTblBuilder tbl_builder(test_env_->exec_env()->frontend(), &pool_);
  tbl_builder.DeclareTuple() << ColumnType(TYPE_INT);
  tbl_builder.DeclareTuple() << ColumnType(TYPE_INT);
  RowDescriptor row_desc(*tbl_builder.Build(), {0, 1}, {false, false});
  RowBatch row_batch(&row_desc, 1, &tracker_);
  std::shared_ptr<arrow::RecordBatch> record_batch;
  Status status = ArrowConverter::ConvertRowBatchToArrowRecordBatch(
      &row_batch, record_batch, mem_pool_.get());
  ASSERT_FALSE(status.ok());
  EXPECT_STR_CONTAINS(status.GetDetail(), "exactly 1 tuple");
}

// The tests below cover lists, maps and structs of every scalar type, nested into each
// other. Complex arrays with nulls also have nulls in their children, and their null
// rows have non-null values in the child arrays.

// Converts complex types into tuples, with and without nulls. Arrays without nulls are
// also converted into non-nullable slots. Slices start at non-zero offsets in the
// collection offsets and the struct fields.
TEST_F(ArrowConverterTest, ComplexTypes) {
  constexpr int SLICE_OFFSET = 3;
  constexpr int SLICE_LENGTH = NUM_ROWS - 8;
  for (bool with_nulls : {true, false}) {
    SCOPED_TRACE(with_nulls ? "with nulls" : "without nulls");
    for (const ColumnCase& c : MakeComplexTypeCases(with_nulls)) {
      SCOPED_TRACE(c.name);
      ConvertAndCheckTuples({c}, 0, NUM_ROWS);
      ConvertAndCheckTuples({SliceCase(c, SLICE_OFFSET, SLICE_LENGTH)}, 0, SLICE_LENGTH);
      // Struct slots are always nullable.
      if (!with_nulls && c.type.IsCollectionType()) {
        ColumnCase non_nullable = c;
        non_nullable.nullable = false;
        ConvertAndCheckTuples({non_nullable}, 0, NUM_ROWS);
      }
    }
  }
}

TEST_F(ArrowConverterTest, ComplexNullsInNonNullableSlot) {
  for (const ColumnCase& c : MakeComplexTypeCases(true)) {
    if (!c.type.IsCollectionType()) continue;
    SCOPED_TRACE(c.name);
    Status status = ConvertToTuples(c.array, c.type, false);
    ASSERT_FALSE(status.ok());
    EXPECT_STR_CONTAINS(status.GetDetail(), "null values for a non-nullable slot");
  }
}

TEST_F(ArrowConverterTest, ComplexTypesInOneTuple) {
  ConvertAndCheckTuples(MakeMixedCases(), 0, NUM_ROWS);
}

TEST_F(ArrowConverterTest, ComplexTypesRowRanges) {
  vector<ColumnCase> cases = MakeComplexTypeCases(true);
  ConvertAndCheckTuples(cases, 100, 300);
  ConvertAndCheckTuples(cases, NUM_ROWS - 1, NUM_ROWS);
  ConvertAndCheckTuples(cases, 0, 0);
}

// The writers of nested values switch to the child arrays of each record batch.
TEST_F(ArrowConverterTest, ReuseConverterWithComplexTypes) {
  constexpr int SLICE_OFFSET = 3;
  constexpr int SLICE_LENGTH = NUM_ROWS - 8;
  vector<ColumnCase> with_nulls = MakeComplexTypeCases(true);
  vector<ColumnCase> without_nulls = MakeComplexTypeCases(false);
  vector<ColumnCase> slices;
  for (const ColumnCase& c : with_nulls) {
    slices.push_back(SliceCase(c, SLICE_OFFSET, SLICE_LENGTH));
  }

  TupleDescriptor* tuple_desc = BuildTupleDesc(with_nulls);
  ArrowToTupleConverter converter(tuple_desc);
  ASSERT_OK(converter.Init(runtime_state_));
  ConvertAndCheckTuples(&converter, tuple_desc, with_nulls, 0, NUM_ROWS);
  ConvertAndCheckTuples(&converter, tuple_desc, without_nulls, 100, 300);
  ConvertAndCheckTuples(&converter, tuple_desc, slices, 0, SLICE_LENGTH);
  ConvertAndCheckTuples(&converter, tuple_desc, with_nulls, NUM_ROWS - 1, NUM_ROWS);
}

// A type mismatch deep inside a complex type does not affect the next record batch.
TEST_F(ArrowConverterTest, ReuseConverterAfterNestedError) {
  ColumnCase int_case = MakeIntCase(true);
  ColumnCase c = MakeListCase(MakeStructCase({int_case, int_case}, true), true);
  ColumnCase wrong =
      MakeListCase(MakeStructCase({int_case, MakeUtf8Case(true)}, true), true);
  TupleDescriptor* tuple_desc = BuildTupleDesc({c});
  ArrowToTupleConverter converter(tuple_desc);
  ASSERT_OK(converter.Init(runtime_state_));

  uint8_t* tuple_mem = mem_pool_->Allocate(NUM_ROWS * tuple_desc->byte_size());
  Status status =
      converter.Convert(*MakeRecordBatch({wrong.array}), tuple_mem, mem_pool_.get());
  ASSERT_FALSE(status.ok());
  EXPECT_STR_CONTAINS(status.GetDetail(), "Mismatching types");

  ConvertAndCheckTuples(&converter, tuple_desc, {c}, 0, NUM_ROWS);
}

TEST_F(ArrowConverterTest, ComplexTypeMismatch) {
  ColumnCase int_case = MakeIntCase(true);
  ColumnCase int_key = MakeIntCase(false);
  ColumnCase string_case = MakeUtf8Case(true);
  ColumnCase string_key = MakeUtf8Case(false);
  ColumnCase int_list = MakeListCase(int_case, true);
  ColumnCase int_map = MakeMapCase(int_key, int_case, true);
  ColumnCase int_string_struct = MakeStructCase({int_case, string_case}, true);
  ColumnType int_int_struct_type =
      MakeStructType({ColumnType(TYPE_INT), ColumnType(TYPE_INT)});

  // Slot types and arrays that do not match them.
  vector<std::pair<ColumnType, ColumnCase>> mismatches = {
      {int_list.type, int_case},
      {int_list.type, int_map},
      {int_list.type, int_string_struct},
      {int_list.type, MakeListCase(string_case, true)},
      {MakeListType(int_list.type), int_list},
      // Arrow maps are lists of key-value structs, but Impala maps are not lists.
      {MakeListType(int_int_struct_type), int_map},
      {int_map.type, int_case},
      {int_map.type, int_list},
      {int_map.type, int_string_struct},
      {int_map.type, MakeListCase(MakeStructCase({int_key, int_case}, true), true)},
      {int_map.type, MakeMapCase(string_key, int_case, true)},
      {int_map.type, MakeMapCase(int_key, string_case, true)},
      {int_string_struct.type, int_case},
      {int_string_struct.type, int_list},
      {int_string_struct.type, int_map},
      {int_string_struct.type, MakeStructCase({int_case}, true)},
      {int_string_struct.type, MakeStructCase({int_case, string_case, int_case}, true)},
      {int_string_struct.type, MakeStructCase({string_case, int_case}, true)},
      {MakeStructType({int_string_struct.type}),
          MakeStructCase({MakeStructCase({int_case, int_case}, true)}, true)},
  };
  for (const auto& [type, c] : mismatches) {
    SCOPED_TRACE(Substitute("$0 into $1", c.name, type.DebugString()));
    Status status = ConvertToTuples(c.array, type);
    ASSERT_FALSE(status.ok());
    EXPECT_STR_CONTAINS(status.GetDetail(), "Mismatching types");
  }
}

// Collection items are allocated from the MemPool passed to Convert().
TEST_F(ArrowConverterTest, CollectionMemLimitExceeded) {
  for (const ColumnCase& c : {MakeListCase(MakeIntCase(true), true),
           MakeMapCase(MakeIntCase(false), MakeIntCase(true), true)}) {
    SCOPED_TRACE(c.name);
    TupleDescriptor* tuple_desc = BuildTupleDesc({c});
    ArrowToTupleConverter converter(tuple_desc);
    ASSERT_OK(converter.Init(runtime_state_));
    uint8_t* tuple_mem = mem_pool_->Allocate(NUM_ROWS * tuple_desc->byte_size());
    MemTracker limited_tracker(100);
    MemPool limited_pool(&limited_tracker);
    Status status =
        converter.Convert(*MakeRecordBatch({c.array}), tuple_mem, &limited_pool);
    EXPECT_TRUE(status.IsMemLimitExceeded()) << status.GetDetail();
    limited_pool.FreeAll();
  }
}

// Converts complex types through row batches, with and without nulls, and also from
// non-nullable slots and slices.
TEST_F(ArrowConverterTest, ToArrowComplexTypes) {
  for (bool with_nulls : {true, false}) {
    SCOPED_TRACE(with_nulls ? "with nulls" : "without nulls");
    for (const ColumnCase& c : MakeComplexTypeCases(with_nulls)) {
      SCOPED_TRACE(c.name);
      RowBatchToArrowAndCheck({c});
      for (int length : {1, 13}) {
        SCOPED_TRACE(Substitute("slice of $0 rows", length));
        RowBatchToArrowAndCheck({SliceCase(c, 3, length)});
      }
      if (!with_nulls && c.type.IsCollectionType()) {
        ColumnCase non_nullable = c;
        non_nullable.nullable = false;
        RowBatchToArrowAndCheck({non_nullable});
      }
    }
  }
}

TEST_F(ArrowConverterTest, ToArrowComplexTypesInOneTuple) {
  RowBatchToArrowAndCheck(MakeMixedCases());
}

// The null tuples are in the rows where the first array is null. All cases have the
// same nesting depth, so all arrays are null in those rows.
TEST_F(ArrowConverterTest, ToArrowComplexTypesNullTuples) {
  vector<ColumnCase> cases;
  for (const ColumnCase& c : MakeComplexTypeCases(true)) {
    if (NestingDepth(c.type) == 1) cases.push_back(c);
  }
  RowBatchToArrowAndCheck(cases, true);
}

TEST_F(ArrowConverterTest, ToArrowComplexTypesEmptyBatch) {
  vector<ColumnCase> cases;
  for (const ColumnCase& c : MakeComplexTypeCases(true)) {
    cases.push_back(SliceCase(c, 0, 0));
  }
  RowBatchToArrowAndCheck(cases);
}

// The fields of null structs are not read, even if their null indicators are not set,
// so they are null in the output.
TEST_F(ArrowConverterTest, ToArrowNullStructFieldsNotRead) {
  ColumnCase c = MakeStructCase(
      {MakeIntCase(true), MakeUtf8Case(true), MakeStructCase({MakeIntCase(true)}, true)},
      true);
  RowBatch* row_batch = MakeRowBatch({c});
  ASSERT_TRUE(row_batch != nullptr);
  const SlotDescriptor* struct_slot_desc =
      row_batch->row_desc()->tuple_descriptors()[0]->slots()[0];
  int num_null_structs = 0;
  for (int row_idx = 0; row_idx < row_batch->num_rows(); ++row_idx) {
    Tuple* tuple = row_batch->GetRow(row_idx)->GetTuple(0);
    if (!tuple->IsNull(struct_slot_desc->null_indicator_offset())) continue;
    ++num_null_structs;
    for (const SlotDescriptor* field :
        struct_slot_desc->children_tuple_descriptor()->slots()) {
      tuple->SetNotNull(field->null_indicator_offset());
    }
  }
  EXPECT_GT(num_null_structs, 0);

  std::shared_ptr<arrow::RecordBatch> record_batch;
  ASSERT_OK(ArrowConverter::ConvertRowBatchToArrowRecordBatch(
      row_batch, record_batch, mem_pool_.get()));
  ASSERT_NO_FATAL_FAILURE(CheckArrowArray(c, *record_batch->column(0)));
  const auto& output = static_cast<const arrow::StructArray&>(*record_batch->column(0));
  for (int row_idx = 0; row_idx < output.length(); ++row_idx) {
    if (!output.IsNull(row_idx)) continue;
    for (int i = 0; i < output.num_fields(); ++i) {
      EXPECT_TRUE(output.field(i)->IsNull(row_idx))
          << "row " << row_idx << " field " << i;
    }
  }
}

TEST_F(ArrowConverterTest, ToArrowComplexTypesMemLimitExceeded) {
  for (const ColumnCase& c : MakeComplexTypeCases(true)) {
    SCOPED_TRACE(c.name);
    RowBatch* row_batch = MakeRowBatch({c});
    ASSERT_TRUE(row_batch != nullptr);
    MemTracker limited_tracker(100);
    MemPool limited_pool(&limited_tracker);
    std::shared_ptr<arrow::RecordBatch> record_batch;
    Status status = ArrowConverter::ConvertRowBatchToArrowRecordBatch(
        row_batch, record_batch, &limited_pool);
    EXPECT_TRUE(status.IsMemLimitExceeded()) << status.GetDetail();
    limited_pool.FreeAll();
  }
}

} // namespace impala

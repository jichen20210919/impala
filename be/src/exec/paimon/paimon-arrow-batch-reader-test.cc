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

#include "exec/paimon/paimon-arrow-batch-reader.h"

#include <memory>
#include <string>
#include <vector>

#include <arrow/api.h>

#include "common/object-pool.h"
#include "gen-cpp/Descriptors_types.h"
#include "rpc/thrift-util.h"
#include "runtime/date-value.h"
#include "runtime/decimal-value.h"
#include "runtime/descriptors.h"
#include "runtime/mem-pool.h"
#include "runtime/mem-tracker.h"
#include "runtime/string-value.h"
#include "runtime/timestamp-value.h"
#include "runtime/timestamp-value.inline.h"
#include "runtime/tuple.h"
#include "testutil/gtest-util.h"
#include "util/bit-util.h"

#include "common/names.h"

namespace impala {

class PaimonArrowBatchReaderTest : public testing::Test {
 protected:
  PaimonArrowBatchReaderTest() : mem_pool_(&tracker_) {}
  ~PaimonArrowBatchReaderTest() { mem_pool_.FreeAll(); }

  /// Creates a tuple descriptor with one nullable slot per type.
  const TupleDescriptor* MakeTupleDesc(const vector<ColumnType>& types) {
    vector<TSlotDescriptor> slots;
    int offset = 0;
    for (int i = 0; i < types.size(); ++i) {
      TSlotDescriptor slot;
      slot.__set_id(i);
      slot.__set_parent(0);
      slot.__set_slotType(types[i].ToThrift());
      slot.__set_materializedPath(vector<int>(1, i));
      slot.__set_byteOffset(offset);
      slot.__set_slotIdx(i);
      slots.push_back(slot);
      offset += BitUtil::RoundUp(types[i].GetSlotSize(), 16);
    }
    const int num_null_bytes = BitUtil::Ceil(types.size(), 8);
    for (int i = 0; i < types.size(); ++i) {
      slots[i].__set_nullIndicatorByte(offset + i / 8);
      slots[i].__set_nullIndicatorBit(i % 8);
    }
    TTupleDescriptor tuple;
    tuple.__set_id(0);
    tuple.__set_byteSize(offset + num_null_bytes);
    tuple.__set_numNullBytes(num_null_bytes);
    TDescriptorTable thrift_tbl;
    thrift_tbl.__set_slotDescriptors(slots);
    thrift_tbl.__set_tupleDescriptors(vector<TTupleDescriptor>(1, tuple));

    TDescriptorTableSerialized serialized;
    ThriftSerializer serializer(false);
    Status status =
        serializer.SerializeToString(&thrift_tbl, &serialized.thrift_desc_tbl);
    DescriptorTbl* desc_tbl = nullptr;
    if (status.ok()) status = DescriptorTbl::Create(&obj_pool_, serialized, &desc_tbl);
    EXPECT_OK(status);
    return status.ok() ? desc_tbl->GetTupleDescriptor(0) : nullptr;
  }

  static shared_ptr<arrow::RecordBatch> MakeBatch(
      const vector<shared_ptr<arrow::Array>>& columns) {
    vector<shared_ptr<arrow::Field>> fields;
    for (int i = 0; i < columns.size(); ++i) {
      fields.push_back(arrow::field("c" + std::to_string(i), columns[i]->type()));
    }
    return arrow::RecordBatch::Make(
        arrow::schema(fields), columns.empty() ? 0 : columns[0]->length(), columns);
  }

  /// Validates 'batch' and materializes 'num_rows' rows from 'start_row'. Returns the
  /// tuples, which stay valid until the next call.
  vector<Tuple*> Materialize(const TupleDescriptor* tuple_desc,
      const arrow::RecordBatch& batch, int start_row, int num_rows) {
    PaimonArrowBatchReader reader(tuple_desc, UTCPTR);
    EXPECT_OK(reader.ValidateBatch(batch));
    tuple_mem_.assign(num_rows * tuple_desc->byte_size(), 0);
    EXPECT_OK(reader.Materialize(batch, start_row, num_rows, tuple_mem_.data(),
        &mem_pool_));
    vector<Tuple*> tuples;
    for (int i = 0; i < num_rows; ++i) {
      tuples.push_back(
          reinterpret_cast<Tuple*>(tuple_mem_.data() + i * tuple_desc->byte_size()));
    }
    return tuples;
  }

  template <typename T>
  static T SlotValue(const Tuple* tuple, const SlotDescriptor* slot) {
    return *reinterpret_cast<const T*>(
        const_cast<Tuple*>(tuple)->GetSlot(slot->tuple_offset()));
  }

  static string StringSlot(const Tuple* tuple, const SlotDescriptor* slot) {
    const StringValue* sv = reinterpret_cast<const StringValue*>(
        const_cast<Tuple*>(tuple)->GetSlot(slot->tuple_offset()));
    return string(sv->Ptr(), sv->Len());
  }

  static bool IsNull(const Tuple* tuple, const SlotDescriptor* slot) {
    return tuple->IsNull(slot->null_indicator_offset());
  }

  MemTracker tracker_;
  MemPool mem_pool_;
  ObjectPool obj_pool_;
  vector<uint8_t> tuple_mem_;
};

TEST_F(PaimonArrowBatchReaderTest, Primitives) {
  const TupleDescriptor* desc = MakeTupleDesc({ColumnType(TYPE_BOOLEAN),
      ColumnType(TYPE_INT), ColumnType(TYPE_BIGINT), ColumnType(TYPE_DOUBLE),
      ColumnType(TYPE_DATE)});
  ASSERT_TRUE(desc != nullptr);
  arrow::BooleanBuilder bools;
  arrow::Int32Builder ints;
  arrow::Int64Builder bigints;
  arrow::DoubleBuilder doubles;
  arrow::Date32Builder dates;
  ASSERT_TRUE(bools.AppendValues(vector<bool>{true, false, true}).ok());
  ASSERT_TRUE(ints.AppendValues(vector<int32_t>{1, 2, 3}).ok());
  ASSERT_TRUE(bigints.Append(10).ok());
  ASSERT_TRUE(bigints.AppendNull().ok());
  ASSERT_TRUE(bigints.Append(30).ok());
  ASSERT_TRUE(doubles.AppendValues(vector<double>{0.5, 1.5, 2.5}).ok());
  ASSERT_TRUE(dates.AppendValues(vector<int32_t>{0, 19000, -1}).ok());
  auto batch = MakeBatch({bools.Finish().ValueOrDie(), ints.Finish().ValueOrDie(),
      bigints.Finish().ValueOrDie(), doubles.Finish().ValueOrDie(),
      dates.Finish().ValueOrDie()});

  // Skip the first row to check that the slice offset is applied.
  vector<Tuple*> tuples = Materialize(desc, *batch, 1, 2);
  const vector<SlotDescriptor*>& slots = desc->slots();
  EXPECT_FALSE(SlotValue<bool>(tuples[0], slots[0]));
  EXPECT_TRUE(SlotValue<bool>(tuples[1], slots[0]));
  EXPECT_EQ(SlotValue<int32_t>(tuples[0], slots[1]), 2);
  EXPECT_EQ(SlotValue<int32_t>(tuples[1], slots[1]), 3);
  EXPECT_TRUE(IsNull(tuples[0], slots[2]));
  EXPECT_FALSE(IsNull(tuples[1], slots[2]));
  EXPECT_EQ(SlotValue<int64_t>(tuples[1], slots[2]), 30);
  EXPECT_EQ(SlotValue<double>(tuples[0], slots[3]), 1.5);
  EXPECT_EQ(SlotValue<int32_t>(tuples[0], slots[4]), DateValue(19000).Value());
  EXPECT_EQ(SlotValue<int32_t>(tuples[1], slots[4]), DateValue(-1).Value());
  for (Tuple* tuple : tuples) {
    for (int i : {0, 1, 3, 4}) EXPECT_FALSE(IsNull(tuple, slots[i]));
  }
}

TEST_F(PaimonArrowBatchReaderTest, Decimals) {
  const TupleDescriptor* desc = MakeTupleDesc({ColumnType::CreateDecimalType(10, 2),
      ColumnType::CreateDecimalType(10, 2), ColumnType::CreateDecimalType(38, 0)});
  ASSERT_TRUE(desc != nullptr);
  // paimon-cpp encoding.
  arrow::Decimal128Builder native(arrow::decimal128(10, 2));
  ASSERT_TRUE(native.Append(arrow::Decimal128(12345)).ok());
  ASSERT_TRUE(native.Append(arrow::Decimal128(-1)).ok());
  // JNI encoding: minimal big-endian two's complement bytes.
  arrow::BinaryBuilder jni;
  ASSERT_TRUE(jni.Append(string("\x30\x39", 2)).ok());
  ASSERT_TRUE(jni.Append(string("\xff", 1)).ok());
  arrow::Decimal128Builder wide(arrow::decimal128(38, 0));
  arrow::Decimal128 big = arrow::Decimal128(1) << 100;
  ASSERT_TRUE(wide.Append(big).ok());
  ASSERT_TRUE(wide.Append(arrow::Decimal128(-2)).ok());
  auto batch = MakeBatch({native.Finish().ValueOrDie(), jni.Finish().ValueOrDie(),
      wide.Finish().ValueOrDie()});

  vector<Tuple*> tuples = Materialize(desc, *batch, 0, 2);
  const vector<SlotDescriptor*>& slots = desc->slots();
  for (int i : {0, 1}) {
    EXPECT_EQ(SlotValue<Decimal8Value>(tuples[0], slots[i]).value(), 12345);
    EXPECT_EQ(SlotValue<Decimal8Value>(tuples[1], slots[i]).value(), -1);
  }
  EXPECT_EQ(SlotValue<Decimal16Value>(tuples[0], slots[2]).value(),
      static_cast<__int128_t>(1) << 100);
  EXPECT_EQ(SlotValue<Decimal16Value>(tuples[1], slots[2]).value(), -2);
}

TEST_F(PaimonArrowBatchReaderTest, Timestamps) {
  const TupleDescriptor* desc =
      MakeTupleDesc({ColumnType(TYPE_TIMESTAMP), ColumnType(TYPE_TIMESTAMP)});
  ASSERT_TRUE(desc != nullptr);
  arrow::TimestampBuilder nanos(arrow::timestamp(arrow::TimeUnit::NANO),
      arrow::default_memory_pool());
  ASSERT_TRUE(nanos.Append(-1).ok());
  ASSERT_TRUE(nanos.Append(1500000000).ok());
  arrow::TimestampBuilder millis(arrow::timestamp(arrow::TimeUnit::MILLI),
      arrow::default_memory_pool());
  ASSERT_TRUE(millis.Append(-1).ok());
  ASSERT_TRUE(millis.Append(1500).ok());
  auto batch = MakeBatch({nanos.Finish().ValueOrDie(), millis.Finish().ValueOrDie()});

  vector<Tuple*> tuples = Materialize(desc, *batch, 0, 2);
  const vector<SlotDescriptor*>& slots = desc->slots();
  EXPECT_EQ(SlotValue<TimestampValue>(tuples[0], slots[0]),
      TimestampValue::FromUnixTimeNanos(-1, 999999999, UTCPTR));
  EXPECT_EQ(SlotValue<TimestampValue>(tuples[1], slots[0]),
      TimestampValue::FromUnixTimeNanos(1, 500000000, UTCPTR));
  EXPECT_EQ(SlotValue<TimestampValue>(tuples[0], slots[1]),
      TimestampValue::FromUnixTimeMicros(-1000, UTCPTR));
  EXPECT_EQ(SlotValue<TimestampValue>(tuples[1], slots[1]),
      TimestampValue::FromUnixTimeMicros(1500000, UTCPTR));
}

TEST_F(PaimonArrowBatchReaderTest, Strings) {
  const TupleDescriptor* desc = MakeTupleDesc({ColumnType(TYPE_STRING),
      ColumnType::CreateVarcharType(3), ColumnType::CreateCharType(5),
      ColumnType(TYPE_STRING)});
  ASSERT_TRUE(desc != nullptr);
  arrow::StringBuilder strings;
  ASSERT_TRUE(strings.Append("skipped").ok());
  ASSERT_TRUE(strings.Append("a").ok());
  ASSERT_TRUE(strings.AppendNull().ok());
  ASSERT_TRUE(strings.Append("hello").ok());
  arrow::StringBuilder varchars;
  ASSERT_TRUE(varchars.AppendValues(vector<string>{"x", "ab", "abcd", ""}).ok());
  arrow::StringBuilder chars;
  ASSERT_TRUE(chars.AppendValues(vector<string>{"x", "ab", "abcdefg", ""}).ok());
  arrow::LargeBinaryBuilder binaries;
  ASSERT_TRUE(
      binaries.AppendValues(vector<string>{"x", "b1", string("\0\1", 2), "b3"}).ok());
  auto batch = MakeBatch({strings.Finish().ValueOrDie(),
      varchars.Finish().ValueOrDie(), chars.Finish().ValueOrDie(),
      binaries.Finish().ValueOrDie()});

  vector<Tuple*> tuples = Materialize(desc, *batch, 1, 3);
  const vector<SlotDescriptor*>& slots = desc->slots();
  EXPECT_EQ(StringSlot(tuples[0], slots[0]), "a");
  EXPECT_TRUE(IsNull(tuples[1], slots[0]));
  EXPECT_EQ(StringSlot(tuples[2], slots[0]), "hello");
  EXPECT_EQ(StringSlot(tuples[0], slots[1]), "ab");
  EXPECT_EQ(StringSlot(tuples[1], slots[1]), "abc");
  EXPECT_EQ(StringSlot(tuples[2], slots[1]), "");
  auto char_slot = [&](int row) {
    return string(reinterpret_cast<char*>(tuples[row]->GetSlot(slots[2]->tuple_offset())),
        5);
  };
  EXPECT_EQ(char_slot(0), "ab   ");
  EXPECT_EQ(char_slot(1), "abcde");
  EXPECT_EQ(char_slot(2), "     ");
  EXPECT_EQ(StringSlot(tuples[0], slots[3]), "b1");
  EXPECT_EQ(StringSlot(tuples[1], slots[3]), string("\0\1", 2));
  EXPECT_EQ(StringSlot(tuples[2], slots[3]), "b3");
}

TEST_F(PaimonArrowBatchReaderTest, ValidateBatch) {
  const TupleDescriptor* desc =
      MakeTupleDesc({ColumnType(TYPE_INT), ColumnType::CreateDecimalType(10, 2)});
  ASSERT_TRUE(desc != nullptr);
  PaimonArrowBatchReader reader(desc, UTCPTR);
  arrow::Int32Builder ints;
  ASSERT_TRUE(ints.Append(1).ok());
  arrow::Int64Builder bigints;
  ASSERT_TRUE(bigints.Append(1).ok());
  arrow::Decimal128Builder decimals(arrow::decimal128(10, 3));
  ASSERT_TRUE(decimals.Append(arrow::Decimal128(1)).ok());
  shared_ptr<arrow::Array> int_array = ints.Finish().ValueOrDie();
  shared_ptr<arrow::Array> bigint_array = bigints.Finish().ValueOrDie();
  shared_ptr<arrow::Array> decimal_array = decimals.Finish().ValueOrDie();

  Status status = reader.ValidateBatch(*MakeBatch({int_array}));
  EXPECT_FALSE(status.ok());
  EXPECT_STR_CONTAINS(status.GetDetail(), "has 1 columns, expected 2");

  status = reader.ValidateBatch(*MakeBatch({bigint_array, decimal_array}));
  EXPECT_FALSE(status.ok());
  EXPECT_STR_CONTAINS(status.GetDetail(), "can't be read into Impala type INT");

  status = reader.ValidateBatch(*MakeBatch({int_array, decimal_array}));
  EXPECT_FALSE(status.ok());
  EXPECT_STR_CONTAINS(status.GetDetail(), "doesn't match Impala type DECIMAL(10,2)");

  // A tuple without slots accepts any batch.
  const TupleDescriptor* no_slots_desc = MakeTupleDesc({});
  ASSERT_TRUE(no_slots_desc != nullptr);
  PaimonArrowBatchReader no_slots_reader(no_slots_desc, UTCPTR);
  EXPECT_OK(no_slots_reader.ValidateBatch(*MakeBatch({bigint_array})));
}

} // namespace impala

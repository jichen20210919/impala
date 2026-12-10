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

#include "exec/paimon/paimon-row-batch-converter.h"

#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include <arrow/api.h>
#include <gutil/strings/substitute.h>

#include "common/object-pool.h"
#include "exprs/scalar-expr-evaluator.h"
#include "exprs/slot-ref.h"
#include "exprs/timezone_db.h"
#include "gen-cpp/Descriptors_types.h"
#include "gen-cpp/Planner_types.h"
#include "gen-cpp/control_service.pb.h"
#include "rpc/thrift-util.h"
#include "runtime/date-value.h"
#include "runtime/decimal-value.h"
#include "runtime/descriptors.h"
#include "runtime/fragment-state.h"
#include "runtime/mem-pool.h"
#include "runtime/mem-tracker.h"
#include "runtime/runtime-state.h"
#include "runtime/string-value.h"
#include "runtime/test-env.h"
#include "runtime/timestamp-value.h"
#include "runtime/timestamp-value.inline.h"
#include "runtime/tuple-row.h"
#include "runtime/tuple.h"
#include "testutil/gtest-util.h"
#include "util/bit-util.h"

#include "common/names.h"

namespace impala {

static Status FromArrow(const arrow::Status& st) {
  return st.ok() ? Status::OK() : Status(st.ToString());
}

class PaimonRowBatchConverterTest : public testing::Test {
 protected:
  PaimonRowBatchConverterTest()
    : mem_pool_(&tracker_), expr_perm_pool_(&tracker_), expr_results_pool_(&tracker_) {}

  ~PaimonRowBatchConverterTest() {
    for (ScalarExprEvaluator* eval : evals_) eval->Close(runtime_state_.get());
    for (ScalarExpr* expr : exprs_) expr->Close();
    if (fragment_state_ != nullptr) fragment_state_->ReleaseResources();
    if (runtime_state_ != nullptr) runtime_state_->ReleaseResources();
    mem_pool_.FreeAll();
    expr_perm_pool_.FreeAll();
    expr_results_pool_.FreeAll();
  }

  virtual void SetUp() override {
    test_env_.reset(new TestEnv());
    ASSERT_OK(test_env_->Init());
  }

  /// Creates a tuple with one nullable slot per type and a SlotRef evaluator per slot.
  void Init(const vector<ColumnType>& types) {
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
    ASSERT_OK(serializer.SerializeToString(&thrift_tbl, &serialized.thrift_desc_tbl));
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::Create(&obj_pool_, serialized, &desc_tbl));
    tuple_desc_ = desc_tbl->GetTupleDescriptor(0);
    row_desc_.reset(new RowDescriptor(tuple_desc_, false));
    runtime_state_.reset(new RuntimeState(TQueryCtx(), test_env_->exec_env(), desc_tbl));
    fragment_state_ = obj_pool_.Add(new FragmentState(runtime_state_->query_state(),
        *obj_pool_.Add(new TPlanFragment()), *obj_pool_.Add(new PlanFragmentCtxPB())));
    for (SlotDescriptor* slot_desc : tuple_desc_->slots()) {
      SlotRef* expr = obj_pool_.Add(new SlotRef(slot_desc));
      ASSERT_OK(expr->Init(*row_desc_, true, fragment_state_));
      exprs_.push_back(expr);
      ScalarExprEvaluator* eval;
      ASSERT_OK(ScalarExprEvaluator::Create(*expr, runtime_state_.get(), &obj_pool_,
          &expr_perm_pool_, &expr_results_pool_, &eval));
      ASSERT_OK(eval->Open(runtime_state_.get()));
      evals_.push_back(eval);
    }
  }

  /// Adds a row whose slot values are set by 'fill'.
  template <typename FillFn>
  void AddRow(const FillFn& fill) {
    Tuple* tuple = Tuple::Create(tuple_desc_->byte_size(), &mem_pool_);
    fill(tuple);
    TupleRow* row = reinterpret_cast<TupleRow*>(mem_pool_.Allocate(sizeof(Tuple*)));
    row->SetTuple(0, tuple);
    rows_.push_back(row);
  }

  void* Slot(Tuple* tuple, int i) { return tuple->GetSlot(SlotOffset(i)); }
  int SlotOffset(int i) { return tuple_desc_->slots()[i]->tuple_offset(); }
  void SetNull(Tuple* tuple, int i) {
    tuple->SetNull(tuple_desc_->slots()[i]->null_indicator_offset());
  }

  PaimonRowBatchConverter::Field MakeField(const string& name, int idx,
      const ColumnType& type, int ts_precision = -1, bool is_ltz = false) {
    PaimonRowBatchConverter::Field field;
    field.name = name;
    field.expr_idx = idx;
    field.type = type;
    field.timestamp_precision = ts_precision;
    field.is_timestamp_ltz = is_ltz;
    return field;
  }

  ObjectPool obj_pool_;
  boost::scoped_ptr<TestEnv> test_env_;
  std::unique_ptr<RuntimeState> runtime_state_;
  FragmentState* fragment_state_ = nullptr;
  MemTracker tracker_;
  MemPool mem_pool_;
  MemPool expr_perm_pool_;
  MemPool expr_results_pool_;
  TupleDescriptor* tuple_desc_ = nullptr;
  std::unique_ptr<RowDescriptor> row_desc_;
  vector<ScalarExpr*> exprs_;
  vector<ScalarExprEvaluator*> evals_;
  vector<TupleRow*> rows_;
};

TEST_F(PaimonRowBatchConverterTest, Primitives) {
  vector<ColumnType> types = {ColumnType(TYPE_BOOLEAN), ColumnType(TYPE_TINYINT),
      ColumnType(TYPE_SMALLINT), ColumnType(TYPE_INT), ColumnType(TYPE_BIGINT),
      ColumnType(TYPE_FLOAT), ColumnType(TYPE_DOUBLE)};
  Init(types);
  AddRow([this](Tuple* t) {
    *reinterpret_cast<bool*>(Slot(t, 0)) = true;
    *reinterpret_cast<int8_t*>(Slot(t, 1)) = -8;
    *reinterpret_cast<int16_t*>(Slot(t, 2)) = 1600;
    *reinterpret_cast<int32_t*>(Slot(t, 3)) = -320000;
    *reinterpret_cast<int64_t*>(Slot(t, 4)) = 6400000000L;
    *reinterpret_cast<float*>(Slot(t, 5)) = 1.5f;
    *reinterpret_cast<double*>(Slot(t, 6)) = -2.25;
  });
  AddRow([this, &types](Tuple* t) {
    for (int i = 0; i < types.size(); ++i) SetNull(t, i);
  });

  vector<PaimonRowBatchConverter::Field> fields;
  vector<int> field_idxs;
  for (int i = 0; i < types.size(); ++i) {
    fields.push_back(MakeField("f" + std::to_string(i), i, types[i]));
    field_idxs.push_back(i);
  }
  PaimonRowBatchConverter converter(fields, &TimezoneDatabase::GetUtcTimezone());
  ASSERT_OK(converter.Init());
  std::shared_ptr<arrow::Array> out;
  ASSERT_OK(converter.Convert(evals_, rows_, field_idxs, arrow::default_memory_pool(),
      &out));
  ASSERT_OK(FromArrow(out->ValidateFull()));
  ASSERT_EQ(2, out->length());
  const auto& s = static_cast<const arrow::StructArray&>(*out);
  EXPECT_TRUE(s.field(0)->type()->Equals(arrow::boolean()));
  EXPECT_TRUE(static_cast<const arrow::BooleanArray&>(*s.field(0)).Value(0));
  EXPECT_EQ(-8, static_cast<const arrow::Int8Array&>(*s.field(1)).Value(0));
  EXPECT_EQ(1600, static_cast<const arrow::Int16Array&>(*s.field(2)).Value(0));
  EXPECT_EQ(-320000, static_cast<const arrow::Int32Array&>(*s.field(3)).Value(0));
  EXPECT_EQ(6400000000L, static_cast<const arrow::Int64Array&>(*s.field(4)).Value(0));
  EXPECT_EQ(1.5f, static_cast<const arrow::FloatArray&>(*s.field(5)).Value(0));
  EXPECT_EQ(-2.25, static_cast<const arrow::DoubleArray&>(*s.field(6)).Value(0));
  for (int i = 0; i < types.size(); ++i) {
    EXPECT_TRUE(s.field(i)->IsValid(0)) << i;
    EXPECT_TRUE(s.field(i)->IsNull(1)) << i;
  }
}

TEST_F(PaimonRowBatchConverterTest, StringsDecimalsAndDates) {
  vector<ColumnType> types = {ColumnType(TYPE_STRING), ColumnType::CreateVarcharType(10),
      ColumnType::CreateCharType(4), ColumnType::CreateDecimalType(9, 2),
      ColumnType::CreateDecimalType(38, 5), ColumnType(TYPE_DATE),
      ColumnType::CreateBinaryType()};
  Init(types);
  string str = "hello";
  string varchar = "vc";
  string bin("\x00\x01\x02", 3);
  AddRow([&, this](Tuple* t) {
    *reinterpret_cast<StringValue*>(Slot(t, 0)) =
        StringValue(const_cast<char*>(str.data()), str.size());
    *reinterpret_cast<StringValue*>(Slot(t, 1)) =
        StringValue(const_cast<char*>(varchar.data()), varchar.size());
    memcpy(Slot(t, 2), "ab  ", 4);
    *reinterpret_cast<Decimal4Value*>(Slot(t, 3)) = Decimal4Value(-12345);
    Decimal16Value d16(static_cast<__int128_t>(123456789012345678L) * 1000000);
    memcpy(Slot(t, 4), &d16, sizeof(d16));
    *reinterpret_cast<DateValue*>(Slot(t, 5)) = DateValue(2024, 2, 29);
    *reinterpret_cast<StringValue*>(Slot(t, 6)) =
        StringValue(const_cast<char*>(bin.data()), bin.size());
  });

  vector<PaimonRowBatchConverter::Field> fields;
  vector<int> field_idxs;
  for (int i = 0; i < types.size(); ++i) {
    fields.push_back(MakeField("f" + std::to_string(i), i, types[i]));
    field_idxs.push_back(i);
  }
  PaimonRowBatchConverter converter(fields, &TimezoneDatabase::GetUtcTimezone());
  ASSERT_OK(converter.Init());
  EXPECT_TRUE(converter.arrow_type(0)->Equals(arrow::utf8()));
  EXPECT_TRUE(converter.arrow_type(1)->Equals(arrow::utf8()));
  EXPECT_TRUE(converter.arrow_type(2)->Equals(arrow::utf8()));
  EXPECT_TRUE(converter.arrow_type(3)->Equals(arrow::decimal128(9, 2)));
  EXPECT_TRUE(converter.arrow_type(4)->Equals(arrow::decimal128(38, 5)));
  EXPECT_TRUE(converter.arrow_type(5)->Equals(arrow::date32()));
  EXPECT_TRUE(converter.arrow_type(6)->Equals(arrow::binary()));
  std::shared_ptr<arrow::Array> out;
  ASSERT_OK(converter.Convert(evals_, rows_, field_idxs, arrow::default_memory_pool(),
      &out));
  ASSERT_OK(FromArrow(out->ValidateFull()));
  const auto& s = static_cast<const arrow::StructArray&>(*out);
  EXPECT_EQ("hello", static_cast<const arrow::StringArray&>(*s.field(0)).GetString(0));
  EXPECT_EQ("vc", static_cast<const arrow::StringArray&>(*s.field(1)).GetString(0));
  EXPECT_EQ("ab  ", static_cast<const arrow::StringArray&>(*s.field(2)).GetString(0));
  EXPECT_EQ("-123.45",
      static_cast<const arrow::Decimal128Array&>(*s.field(3)).FormatValue(0));
  EXPECT_EQ("1234567890123456780.00000",
      static_cast<const arrow::Decimal128Array&>(*s.field(4)).FormatValue(0));
  int32_t days;
  ASSERT_TRUE(DateValue(2024, 2, 29).ToDaysSinceEpoch(&days));
  EXPECT_EQ(days, static_cast<const arrow::Date32Array&>(*s.field(5)).Value(0));
  EXPECT_EQ(bin, static_cast<const arrow::BinaryArray&>(*s.field(6)).GetString(0));
}

TEST_F(PaimonRowBatchConverterTest, Timestamps) {
  vector<ColumnType> types(5, ColumnType(TYPE_TIMESTAMP));
  Init(types);
  TimestampValue ts = TimestampValue::ParseSimpleDateFormat(
      "2024-01-02 03:04:05.123456789");
  ASSERT_TRUE(ts.HasDateAndTime());
  AddRow([&, this](Tuple* t) {
    for (int i = 0; i < types.size(); ++i) {
      *reinterpret_cast<TimestampValue*>(Slot(t, i)) = ts;
    }
  });
  vector<PaimonRowBatchConverter::Field> fields = {
      MakeField("s", 0, types[0], 0), MakeField("ms", 1, types[1], 3),
      MakeField("us", 2, types[2], 6), MakeField("ns", 3, types[3], 9),
      MakeField("ltz", 4, types[4], 6, true)};
  ASSERT_OK(TimezoneDatabase::LoadZoneInfoBeTestOnly(
      Substitute("$0/testdata/tzdb_tiny", getenv("IMPALA_HOME"))));
  const Timezone* tz = TimezoneDatabase::FindTimezone("CET");
  ASSERT_TRUE(tz != nullptr);
  PaimonRowBatchConverter converter(fields, tz);
  ASSERT_OK(converter.Init());
  std::shared_ptr<arrow::Array> out;
  ASSERT_OK(converter.Convert(evals_, rows_, {0, 1, 2, 3, 4},
      arrow::default_memory_pool(), &out));
  ASSERT_OK(FromArrow(out->ValidateFull()));
  const auto& s = static_cast<const arrow::StructArray&>(*out);
  const int64_t secs = 1704164645L;
  auto value = [&s](int i) {
    return static_cast<const arrow::TimestampArray&>(*s.field(i)).Value(0);
  };
  EXPECT_EQ(secs, value(0));
  EXPECT_EQ(secs * 1000 + 123, value(1));
  EXPECT_EQ(secs * 1000000 + 123456, value(2));
  EXPECT_EQ(secs * 1000000000 + 123456789, value(3));
  // CET is UTC+1 in January.
  EXPECT_EQ((secs - 3600) * 1000000 + 123456, value(4));
}

TEST_F(PaimonRowBatchConverterTest, SubsetAndUnsupported) {
  vector<ColumnType> types = {ColumnType(TYPE_INT), ColumnType(TYPE_BIGINT)};
  Init(types);
  for (int i = 0; i < 3; ++i) {
    AddRow([this, i](Tuple* t) {
      *reinterpret_cast<int32_t*>(Slot(t, 0)) = i;
      *reinterpret_cast<int64_t*>(Slot(t, 1)) = i * 10;
    });
  }
  vector<PaimonRowBatchConverter::Field> fields = {
      MakeField("a", 0, types[0]), MakeField("b", 1, types[1])};
  PaimonRowBatchConverter converter(fields, &TimezoneDatabase::GetUtcTimezone());
  ASSERT_OK(converter.Init());
  vector<TupleRow*> subset = {rows_[2], rows_[0]};
  std::shared_ptr<arrow::Array> out;
  ASSERT_OK(converter.Convert(evals_, subset, {1}, arrow::default_memory_pool(), &out));
  const auto& s = static_cast<const arrow::StructArray&>(*out);
  ASSERT_EQ(1, s.num_fields());
  EXPECT_EQ("b", s.type()->field(0)->name());
  EXPECT_EQ(20, static_cast<const arrow::Int64Array&>(*s.field(0)).Value(0));
  EXPECT_EQ(0, static_cast<const arrow::Int64Array&>(*s.field(0)).Value(1));

  PaimonRowBatchConverter bad_precision(
      {MakeField("t", 0, ColumnType(TYPE_TIMESTAMP), 4)},
      &TimezoneDatabase::GetUtcTimezone());
  EXPECT_FALSE(bad_precision.Init().ok());
}

} // namespace impala

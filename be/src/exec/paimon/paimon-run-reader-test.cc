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

#include "exec/paimon/paimon-key-comparator.h"
#include "exec/paimon/paimon-parquet-run-reader.h"
#include "exec/paimon/paimon-run-reader.h"

#include <cstring>

#include "testutil/gtest-util.h"
#include "runtime/string-value.h"
#include "runtime/tuple.h"

#include "common/names.h"
#include "gen-cpp/PaimonObjects_generated.h"

using org::apache::impala::fb::CreateFbPaimonDeletionVectorDirect;
using org::apache::impala::fb::CreateFbPaimonMergeFileDirect;
using org::apache::impala::fb::CreateFbPaimonMergeSplitDirect;
using org::apache::impala::fb::FbPaimonMergeFile;
using org::apache::impala::fb::FbPaimonMergeSplit;

namespace impala {

namespace {

PaimonKeyValue IntRow(int32_t key, int64_t sequence, int64_t file_position) {
  PaimonKeyValue kv;
  kv.key_fields.push_back(
      PaimonKeyField::FromBytes(ColumnType(TYPE_INT), &key, sizeof(key)));
  kv.sequence = sequence;
  kv.value_kind = PAIMON_KIND_INSERT;
  kv.file_position = file_position;
  return kv;
}

} // namespace

TEST(PaimonRunReaderTest, LevelZeroFilesStaySeparateRuns) {
  EXPECT_FALSE(ConcatenatesRunLevel(0));
  EXPECT_FALSE(ConcatenatesRunLevel(1));

  flatbuffers::FlatBufferBuilder fbb;
  vector<flatbuffers::Offset<FbPaimonMergeFile>> files;
  files.push_back(CreateFbPaimonMergeFileDirect(
      fbb, "bucket-0/a.parquet", 0, 10, 10, "parquet", 0, /* level */ 0,
      /* file_index */ 0));
  files.push_back(CreateFbPaimonMergeFileDirect(
      fbb, "bucket-0/b.parquet", 0, 10, 10, "parquet", 0, /* level */ 0,
      /* file_index */ 1));
  files.push_back(CreateFbPaimonMergeFileDirect(
      fbb, "bucket-0/c.parquet", 0, 10, 10, "parquet", 0, /* level */ 1,
      /* file_index */ 2));
  auto split_off = CreateFbPaimonMergeSplitDirect(
      fbb, /* split_id */ 7, /* bucket */ 0, "deduplicate",
      /* partition_values */ nullptr, &files);
  fbb.Finish(split_off);
  auto* split = flatbuffers::GetRoot<FbPaimonMergeSplit>(fbb.GetBufferPointer());

  vector<PaimonRunMetadata> runs;
  ASSERT_OK(OrderedRunsFromMergeSplit(split, &runs));
  ASSERT_EQ(3, runs.size());
  EXPECT_EQ("bucket-0/a.parquet", runs[0].path);
  EXPECT_EQ("bucket-0/b.parquet", runs[1].path);
  EXPECT_EQ("bucket-0/c.parquet", runs[2].path);
  EXPECT_EQ(0, runs[0].level);
  EXPECT_EQ(0, runs[1].level);
  EXPECT_EQ(1, runs[2].level);
  EXPECT_EQ(0, runs[0].file_index);
  EXPECT_EQ(1, runs[1].file_index);
  EXPECT_EQ(2, runs[2].file_index);
  EXPECT_FALSE(runs[0].has_deletion_vector);
}

TEST(PaimonRunReaderTest, MemoryRunsKeepFileOrder) {
  PaimonRunMetadata left_meta;
  left_meta.path = "bucket-0/a.parquet";
  left_meta.level = 0;
  left_meta.file_index = 0;
  PaimonRunMetadata right_meta;
  right_meta.path = "bucket-0/b.parquet";
  right_meta.level = 0;
  right_meta.file_index = 1;

  // File order is 10 then 2. A string sort would flip them; a merge would too.
  vector<PaimonKeyValue> left_rows;
  left_rows.push_back(IntRow(10, 1, 0));
  left_rows.push_back(IntRow(2, 1, 1));
  vector<PaimonKeyValue> right_rows;
  right_rows.push_back(IntRow(2, 2, 0));

  PaimonMemoryRunReader left(left_meta, std::move(left_rows));
  PaimonMemoryRunReader right(right_meta, std::move(right_rows));
  ASSERT_OK(left.Open(nullptr));
  ASSERT_OK(right.Open(nullptr));

  PaimonKeyValueBatch batch;
  bool eos = false;
  ASSERT_OK(left.Next(&batch, &eos));
  ASSERT_EQ(2, batch.rows.size());
  EXPECT_TRUE(eos);
  PaimonKeyComparator cmp;
  EXPECT_GT(cmp.CompareKeys(batch.rows[0], batch.rows[1]), 0);
  EXPECT_EQ(0, batch.rows[0].file_position);
  EXPECT_EQ(1, batch.rows[1].file_position);

  PaimonKeyValueBatch other;
  bool other_eos = false;
  ASSERT_OK(right.Next(&other, &other_eos));
  ASSERT_EQ(1, other.rows.size());
  EXPECT_EQ(0, other.rows[0].file_position);
  EXPECT_EQ("bucket-0/b.parquet", right.metadata().path);
  left.Close(nullptr);
  right.Close(nullptr);
}

TEST(PaimonRunReaderTest, KeySlotsUseTypedOrder) {
  alignas(8) char two_buf[16];
  alignas(8) char ten_buf[16];
  memset(two_buf, 0, sizeof(two_buf));
  memset(ten_buf, 0, sizeof(ten_buf));
  NullIndicatorOffset not_null(0, -1);
  *reinterpret_cast<int32_t*>(
      reinterpret_cast<Tuple*>(two_buf)->GetSlot(4)) = 2;
  *reinterpret_cast<int32_t*>(
      reinterpret_cast<Tuple*>(ten_buf)->GetSlot(4)) = 10;
  PaimonKeyField two = KeyFieldFromSlotBytes(
      reinterpret_cast<Tuple*>(two_buf), ColumnType(TYPE_INT), not_null, 4);
  PaimonKeyField ten = KeyFieldFromSlotBytes(
      reinterpret_cast<Tuple*>(ten_buf), ColumnType(TYPE_INT), not_null, 4);
  EXPECT_LT(PaimonKeyComparator::CompareField(two, ten), 0);

  const char lexical_ten[] = {'1', '0'};
  const char lexical_two[] = {'2'};
  alignas(StringValue) char ten_str[sizeof(StringValue)];
  alignas(StringValue) char two_str[sizeof(StringValue)];
  memset(ten_str, 0, sizeof(ten_str));
  memset(two_str, 0, sizeof(two_str));
  new (ten_str) StringValue(const_cast<char*>(lexical_ten), 2);
  new (two_str) StringValue(const_cast<char*>(lexical_two), 1);
  PaimonKeyField ten_text = KeyFieldFromSlotBytes(
      reinterpret_cast<Tuple*>(ten_str), ColumnType(TYPE_STRING), not_null, 0);
  PaimonKeyField two_text = KeyFieldFromSlotBytes(
      reinterpret_cast<Tuple*>(two_str), ColumnType(TYPE_STRING), not_null, 0);
  EXPECT_LT(PaimonKeyComparator::CompareField(ten_text, two_text), 0);

  const char embedded[] = {'a', '\0', 'b'};
  const char short_a[] = {'a'};
  alignas(StringValue) char embedded_buf[sizeof(StringValue)];
  alignas(StringValue) char short_buf[sizeof(StringValue)];
  memset(embedded_buf, 0, sizeof(embedded_buf));
  memset(short_buf, 0, sizeof(short_buf));
  new (embedded_buf) StringValue(const_cast<char*>(embedded), 3);
  new (short_buf) StringValue(const_cast<char*>(short_a), 1);
  PaimonKeyField with_nul = KeyFieldFromSlotBytes(
      reinterpret_cast<Tuple*>(embedded_buf), ColumnType(TYPE_STRING), not_null, 0);
  PaimonKeyField just_a = KeyFieldFromSlotBytes(
      reinterpret_cast<Tuple*>(short_buf), ColumnType(TYPE_STRING), not_null, 0);
  EXPECT_NE(PaimonKeyComparator::CompareField(with_nul, just_a), 0);

  alignas(8) char null_buf[16];
  memset(null_buf, 0, sizeof(null_buf));
  null_buf[0] = 1;
  NullIndicatorOffset nullable(0, 0);
  *reinterpret_cast<int32_t*>(
      reinterpret_cast<Tuple*>(null_buf)->GetSlot(4)) = 0;
  PaimonKeyField null_key = KeyFieldFromSlotBytes(
      reinterpret_cast<Tuple*>(null_buf), ColumnType(TYPE_INT), nullable, 4);
  EXPECT_TRUE(null_key.is_null);
  EXPECT_LT(PaimonKeyComparator::CompareField(null_key, two), 0);
}

TEST(PaimonRunReaderTest, DeletionVectorWithoutBitmapFailsClosed) {
  PaimonRunMetadata dv_meta;
  dv_meta.path = "bucket-0/a.parquet";
  dv_meta.has_deletion_vector = true;
  PaimonMemoryRunReader memory_reader(dv_meta, {});
  Status memory_status = memory_reader.Open(nullptr);
  EXPECT_FALSE(memory_status.ok());
  EXPECT_NE(string::npos, memory_status.GetDetail().find("deletion vector"));
}

TEST(PaimonRunReaderTest, DeletionVectorDropsPositionsBeforeMerge) {
  PaimonRunMetadata meta;
  meta.path = "bucket-0/a.parquet";
  meta.has_deletion_vector = true;
  vector<PaimonKeyValue> rows;
  rows.push_back(IntRow(1, 1, 0));
  rows.push_back(IntRow(2, 1, 1));
  rows.push_back(IntRow(3, 1, 2));
  PaimonMemoryRunReader reader(meta, std::move(rows), {1});
  ASSERT_OK(reader.Open(nullptr));
  PaimonKeyValueBatch batch;
  bool eos = false;
  ASSERT_OK(reader.Next(&batch, &eos));
  EXPECT_TRUE(eos);
  ASSERT_EQ(2, batch.rows.size());
  EXPECT_EQ(0, batch.rows[0].file_position);
  EXPECT_EQ(2, batch.rows[1].file_position);
  reader.Close(nullptr);
}

TEST(PaimonRunReaderTest, OrcAndAvroFormatGates) {
  flatbuffers::FlatBufferBuilder orc_fbb;
  auto orc = CreateFbPaimonMergeFileDirect(
      orc_fbb, "bucket-0/a.orc", 0, 10, 10, "orc", 0, 0, 0);
  orc_fbb.Finish(orc);
  auto* orc_file = flatbuffers::GetRoot<FbPaimonMergeFile>(orc_fbb.GetBufferPointer());
  // ORC is an allowed ordered-run format. Open still needs a scan host.
  PaimonParquetRunReader orc_reader(
      nullptr, nullptr, orc_file, {}, nullptr, nullptr, nullptr);
  Status orc_status = orc_reader.Open(nullptr);
  EXPECT_FALSE(orc_status.ok());
  EXPECT_NE(string::npos, orc_status.GetDetail().find("scan host"));

  flatbuffers::FlatBufferBuilder avro_fbb;
  auto avro = CreateFbPaimonMergeFileDirect(
      avro_fbb, "bucket-0/a.avro", 0, 10, 10, "avro", 0, 0, 0);
  avro_fbb.Finish(avro);
  auto* avro_file =
      flatbuffers::GetRoot<FbPaimonMergeFile>(avro_fbb.GetBufferPointer());
  PaimonParquetRunReader avro_reader(
      nullptr, nullptr, avro_file, {}, nullptr, nullptr, nullptr);
  Status avro_status = avro_reader.Open(nullptr);
  EXPECT_FALSE(avro_status.ok());
  EXPECT_NE(string::npos, avro_status.GetDetail().find("parquet and orc"));
}

TEST(PaimonRunReaderTest, LoadedDvWithoutHostStillNeedsIoContext) {
  flatbuffers::FlatBufferBuilder dv_fbb;
  auto dv = CreateFbPaimonDeletionVectorDirect(dv_fbb, "bucket-0/dv.bin", 0, 8, 1);
  auto parquet = CreateFbPaimonMergeFileDirect(
      dv_fbb, "bucket-0/a.parquet", 0, 10, 10, "parquet", 0, 0, 0, dv);
  dv_fbb.Finish(parquet);
  auto* dv_file = flatbuffers::GetRoot<FbPaimonMergeFile>(dv_fbb.GetBufferPointer());
  PaimonParquetRunReader dv_reader(
      nullptr, nullptr, dv_file, {}, nullptr, nullptr, nullptr);
  Status dv_status = dv_reader.Open(nullptr);
  EXPECT_FALSE(dv_status.ok());
  EXPECT_NE(string::npos, dv_status.GetDetail().find("scan host"));
}

} // namespace impala

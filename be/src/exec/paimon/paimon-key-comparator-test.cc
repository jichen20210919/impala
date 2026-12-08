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

#include "testutil/gtest-util.h"

#include "common/names.h"

namespace impala {

namespace {

PaimonKeyField IntField(int32_t value) {
  return PaimonKeyField::FromBytes(ColumnType(TYPE_INT), &value, sizeof(value));
}

PaimonKeyField StringField(const string& value) {
  return PaimonKeyField::FromBytes(
      ColumnType(TYPE_STRING), value.data(), static_cast<int>(value.size()));
}

PaimonKeyValue KeyOf(PaimonKeyField field, int64_t sequence, int8_t kind) {
  PaimonKeyValue kv;
  kv.key_fields.push_back(std::move(field));
  kv.sequence = sequence;
  kv.value_kind = kind;
  return kv;
}

} // namespace

TEST(PaimonKeyComparatorTest, IntOrderIsNumericNotLexical) {
  PaimonKeyComparator cmp;
  // Printed forms "10" and "2" would order the wrong way.
  PaimonKeyValue two = KeyOf(IntField(2), 0, PAIMON_KIND_INSERT);
  PaimonKeyValue ten = KeyOf(IntField(10), 0, PAIMON_KIND_INSERT);
  EXPECT_LT(cmp.CompareKeys(two, ten), 0);
  EXPECT_GT(cmp.CompareKeys(ten, two), 0);
  PaimonKeyField lexical_ten = StringField("10");
  PaimonKeyField lexical_two = StringField("2");
  EXPECT_LT(PaimonKeyComparator::CompareField(lexical_ten, lexical_two), 0);
}

TEST(PaimonKeyComparatorTest, NullsSortFirst) {
  PaimonKeyComparator cmp;
  PaimonKeyValue null_key =
      KeyOf(PaimonKeyField::Null(ColumnType(TYPE_INT)), 0, PAIMON_KIND_INSERT);
  PaimonKeyValue zero = KeyOf(IntField(0), 0, PAIMON_KIND_INSERT);
  EXPECT_LT(cmp.CompareKeys(null_key, zero), 0);
  EXPECT_GT(cmp.CompareKeys(zero, null_key), 0);
  EXPECT_EQ(cmp.CompareKeys(null_key, null_key), 0);
}

TEST(PaimonKeyComparatorTest, MultiColumnAndSequence) {
  PaimonKeyComparator cmp;
  PaimonKeyValue a;
  a.key_fields.push_back(IntField(1));
  a.key_fields.push_back(StringField("b"));
  a.sequence = 1;
  a.value_kind = PAIMON_KIND_INSERT;
  PaimonKeyValue b = a;
  b.key_fields[1] = StringField("a");
  PaimonKeyValue c = a;
  c.key_fields[0] = IntField(2);
  EXPECT_GT(cmp.CompareKeys(a, b), 0);
  EXPECT_LT(cmp.CompareKeys(a, c), 0);

  PaimonKeyValue newer = a;
  newer.sequence = 9;
  newer.value_kind = PAIMON_KIND_DELETE;
  EXPECT_EQ(cmp.CompareKeys(a, newer), 0);
  EXPECT_LT(cmp.Compare(a, newer), 0);

  PaimonKeyValue same_seq = a;
  same_seq.value_kind = PAIMON_KIND_DELETE;
  EXPECT_LT(cmp.Compare(a, same_seq), 0);
}

TEST(PaimonKeyComparatorTest, StringBytesNotPrintedForm) {
  PaimonKeyComparator cmp;
  // A trailing NUL is part of the key. Printing would drop it.
  string with_nul("a");
  with_nul.push_back('\0');
  with_nul.push_back('b');
  PaimonKeyValue plain = KeyOf(StringField("a"), 0, PAIMON_KIND_INSERT);
  PaimonKeyValue raw = KeyOf(StringField(with_nul), 0, PAIMON_KIND_INSERT);
  EXPECT_LT(cmp.CompareKeys(plain, raw), 0);
  EXPECT_NE(cmp.CompareKeys(plain, raw), 0);
}

} // namespace impala

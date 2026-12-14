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

package org.apache.impala.catalog.paimon;

import org.apache.impala.thrift.TPaimonTableSink;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class PaimonOverwriteSpecTest {
  @Test
  public void fromFinalizeParamsDynamic() {
    PaimonOverwriteSpec spec = PaimonOverwriteSpec.fromFinalizeParams(true, null);
    Assert.assertEquals(PaimonOverwriteSpec.Scope.DYNAMIC_PARTITION, spec.getScope());
  }

  @Test
  public void fromFinalizeParamsWholeTable() {
    PaimonOverwriteSpec spec =
        PaimonOverwriteSpec.fromFinalizeParams(true, Collections.emptyMap());
    Assert.assertEquals(PaimonOverwriteSpec.Scope.WHOLE_TABLE, spec.getScope());
    Assert.assertTrue(spec.getStaticPartition().isEmpty());
  }

  @Test
  public void fromFinalizeParamsStatic() {
    Map<String, String> part = Collections.singletonMap("dt", "2024-01-01");
    PaimonOverwriteSpec spec = PaimonOverwriteSpec.fromFinalizeParams(true, part);
    Assert.assertEquals(PaimonOverwriteSpec.Scope.STATIC_PARTITION, spec.getScope());
    Assert.assertEquals("2024-01-01", spec.getStaticPartition().get("dt"));
  }

  @Test
  public void applyToTableSinkRoundTrip() {
    Map<String, String> part = Collections.singletonMap("dt", "d1");
    PaimonOverwriteSpec spec = PaimonOverwriteSpec.fromFinalizeParams(true, part);
    TPaimonTableSink sink = new TPaimonTableSink();
    spec.applyToTableSink(sink);
    PaimonOverwriteSpec roundTrip = PaimonOverwriteSpec.fromTableSink(sink);
    Assert.assertEquals(spec.getScope(), roundTrip.getScope());
    Assert.assertEquals("d1", roundTrip.getStaticPartition().get("dt"));
  }
}
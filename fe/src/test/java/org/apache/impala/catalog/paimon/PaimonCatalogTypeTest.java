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

package org.apache.impala.catalog.paimon;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.thrift.TPaimonCatalog;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Unit tests for Paimon catalog type selection and REST catalog property checks.
 */
public class PaimonCatalogTypeTest {
  @Test
  public void testGetTPaimonCatalog() {
    assertEquals(TPaimonCatalog.HIVE_CATALOG, PaimonUtil.getTPaimonCatalog((String) null));
    assertEquals(TPaimonCatalog.HIVE_CATALOG, PaimonUtil.getTPaimonCatalog("hive"));
    assertEquals(TPaimonCatalog.HADOOP_CATALOG, PaimonUtil.getTPaimonCatalog("hadoop"));
    assertEquals(TPaimonCatalog.REST_CATALOG, PaimonUtil.getTPaimonCatalog("rest"));
    assertEquals(TPaimonCatalog.REST_CATALOG, PaimonUtil.getTPaimonCatalog("REST"));
    try {
      PaimonUtil.getTPaimonCatalog("jdbc");
      fail("expected IllegalArgumentException for unknown catalog");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testCreateRestCatalogRequiresUri() {
    try {
      PaimonUtil.createRestCatalog(Collections.emptyMap());
      fail("expected ImpalaRuntimeException when URI is missing");
    } catch (ImpalaRuntimeException e) {
      // expected
    }
    Map<String, String> props = new HashMap<>();
    props.put(PaimonUtil.PAIMON_REST_URI, "");
    try {
      PaimonUtil.createRestCatalog(props);
      fail("expected ImpalaRuntimeException when URI is empty");
    } catch (ImpalaRuntimeException e) {
      // expected
    }
  }
}

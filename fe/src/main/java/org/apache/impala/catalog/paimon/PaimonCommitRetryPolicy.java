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

import org.apache.impala.common.ImpalaRuntimeException;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Bounded retry classification for catalogd Paimon commit. Paimon core already retries
 * manifest conflicts; this policy covers transient transport/IO failures outside that loop.
 */
public final class PaimonCommitRetryPolicy {
  public static final int MAX_OUTER_ATTEMPTS = 3;

  private PaimonCommitRetryPolicy() {}

  public static boolean isRetryable(Throwable error) {
    if (error instanceof ImpalaRuntimeException) {
      String msg = error.getMessage();
      if (msg != null && (msg.contains("must not emit compact increments")
          || msg.contains("must not delete existing data files")
          || msg.contains("commit message digest mismatch"))) {
        return false;
      }
    }
    Throwable cause = error;
    while (cause != null) {
      if (cause instanceof IOException || cause instanceof SocketTimeoutException) {
        return true;
      }
      cause = cause.getCause();
    }
    return false;
  }

  public static void sleepBeforeRetry(int attempt) throws InterruptedException {
    long baseMs = 100L * (1L << Math.min(attempt, 4));
    long jitter = ThreadLocalRandom.current().nextLong(baseMs);
    Thread.sleep(jitter);
  }
}
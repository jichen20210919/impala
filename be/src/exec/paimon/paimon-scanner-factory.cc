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

#include "exec/paimon/paimon-scanner-factory.h"
#include "exec/paimon/paimon-jni-scanner.h"
#include "exec/paimon/paimon-native-scanner.h"

namespace impala {

PaimonScannerBase* PaimonScannerFactory::CreateScanner(
    RuntimeState* state, PaimonScanNode& paimon_scan_node) {
  const TPaimonScanNode& t_scan_node = paimon_scan_node.scan_node_;
  PaimonScannerBase* scanner = nullptr;
  if (t_scan_node.paimon_scan_type == TPaimonScanType::PAIMON_SCAN_NATIVE) {
    scanner = new PaimonNativeScanner(paimon_scan_node);
  } else {
    scanner = new PaimonJniScanner(paimon_scan_node);
  }
  DCHECK(scanner != nullptr);
  return scanner;
}

} // namespace impala

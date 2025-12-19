##############################################################################
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
##############################################################################

# - Find paimon-cpp Impala bundle (headers and libpaimon_impala.so)
# This module defines
#  PAIMON_INCLUDE_DIR, directory containing headers
#  PAIMON_DYNAMIC_LIBS, path to libpaimon_impala.so
#  PAIMON_FOUND
set(PAIMON_ROOT
  $ENV{IMPALA_TOOLCHAIN_PACKAGES_HOME}/paimon-cpp-$ENV{IMPALA_PAIMON_CPP_VERSION})

set(PAIMON_SEARCH_HEADER_PATHS ${PAIMON_ROOT}/include)

set(PAIMON_SEARCH_LIB_PATH ${PAIMON_ROOT}/lib)

find_path(PAIMON_INCLUDE_DIR NAMES paimon/api.h paimon/catalog/catalog.h PATHS
  ${PAIMON_SEARCH_HEADER_PATHS}
  # make sure we don't accidentally pick up a different version
  NO_DEFAULT_PATH)

find_library(PAIMON_DYNAMIC_LIB NAMES libpaimon_impala.so PATHS
  ${PAIMON_SEARCH_LIB_PATH}
  NO_DEFAULT_PATH
  DOC "Paimon Impala bundle")

if (NOT PAIMON_INCLUDE_DIR OR NOT PAIMON_DYNAMIC_LIB)
  message(FATAL_ERROR "Paimon includes and libraries NOT found. "
    "Looked for headers in ${PAIMON_SEARCH_HEADER_PATHS}, "
    "and for libpaimon_impala.so in ${PAIMON_SEARCH_LIB_PATH}")
  set(PAIMON_FOUND FALSE)
else()
  set(PAIMON_DYNAMIC_LIBS ${PAIMON_DYNAMIC_LIB})
  set(PAIMON_FOUND TRUE)
endif()

mark_as_advanced(
  PAIMON_INCLUDE_DIR
  PAIMON_DYNAMIC_LIB
  PAIMON_DYNAMIC_LIBS
  PAIMON_FOUND
)

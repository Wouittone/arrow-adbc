/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#define ADBC_EXPORT
#include <arrow-adbc/adbc.h>
#include <arrow-adbc/adbc_driver_manager.h>
#include <stddef.h>
#include <string.h>

// The Java binding currently supports 64-bit ABIs only.
_Static_assert(sizeof(struct AdbcError) == 48, "AdbcError");
_Static_assert(offsetof(struct AdbcError, release) == 24, "AdbcError.release");
_Static_assert(sizeof(struct AdbcErrorDetail) == 24, "AdbcErrorDetail");
_Static_assert(sizeof(struct AdbcPartitions) == 40, "AdbcPartitions");
_Static_assert(offsetof(struct AdbcPartitions, release) == 32, "AdbcPartitions.release");
_Static_assert(sizeof(struct AdbcDatabase) == 16, "AdbcDatabase");
_Static_assert(sizeof(struct AdbcConnection) == 16, "AdbcConnection");
_Static_assert(sizeof(struct AdbcStatement) == 16, "AdbcStatement");

static int released_errors;
static int released_partitions;
static uint8_t bytes[] = {42, 0, 7};
static const uint8_t* descriptors[] = {bytes};
static const size_t lengths[] = {sizeof(bytes)};

static void ReleaseError(struct AdbcError* error) {
  released_errors++;
  bytes[0] = 0;
  error->release = NULL;
}

static void ReleasePartitions(struct AdbcPartitions* partitions) {
  released_partitions++;
  bytes[0] = 0;
  partitions->release = NULL;
}

AdbcStatusCode AdbcDatabaseNew(struct AdbcDatabase* db, struct AdbcError* error) {
  return ADBC_STATUS_OK;
}

AdbcStatusCode AdbcDatabaseSetOption(struct AdbcDatabase* db, const char* key,
                                     const char* value, struct AdbcError* error) {
  return ADBC_STATUS_OK;
}

AdbcStatusCode AdbcDriverManagerDatabaseSetLoadFlags(struct AdbcDatabase* db,
                                                     AdbcLoadFlags flags,
                                                     struct AdbcError* error) {
  return ADBC_STATUS_OK;
}

AdbcStatusCode AdbcDatabaseInit(struct AdbcDatabase* db, struct AdbcError* error) {
  if (error->vendor_code != ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA)
    return ADBC_STATUS_UNKNOWN;
  bytes[0] = 42;
  error->message = "fixture error";
  memcpy(error->sqlstate, "HY000", 5);
  error->release = ReleaseError;
  return ADBC_STATUS_INVALID_ARGUMENT;
}

int AdbcErrorGetDetailCount(const struct AdbcError* error) { return 1; }

struct AdbcErrorDetail AdbcErrorGetDetail(const struct AdbcError* error, int index) {
  struct AdbcErrorDetail detail = {"binary", bytes, sizeof(bytes)};
  return detail;
}

AdbcStatusCode AdbcStatementExecutePartitions(struct AdbcStatement* stmt,
                                              struct ArrowSchema* schema,
                                              struct AdbcPartitions* out, int64_t* rows,
                                              struct AdbcError* error) {
  bytes[0] = 42;
  out->num_partitions = 1;
  out->partitions = descriptors;
  out->partition_lengths = lengths;
  out->release = ReleasePartitions;
  *rows = 17;
  return ADBC_STATUS_OK;
}

AdbcStatusCode AdbcDatabaseRelease(struct AdbcDatabase* db, struct AdbcError* error) {
  return released_errors == 1 && released_partitions == 1 ? ADBC_STATUS_OK
                                                          : ADBC_STATUS_INVALID_STATE;
}

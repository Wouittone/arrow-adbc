/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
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
package org.apache.arrow.adbc.driver.ffm;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.AdbcStatusCode;
import org.apache.arrow.adbc.core.ErrorDetail;
import org.apache.arrow.adbc.core.PartitionDescriptor;

/** Low-level ADBC driver-manager calls. Struct layouts are derived from the ADBC C headers. */
final class NativeAdbc {
  private static final Linker LINKER = Linker.nativeLinker();
  private static final ValueLayout.OfByte C_STATUS = ValueLayout.JAVA_BYTE;
  private static final ValueLayout.OfInt C_INT = ValueLayout.JAVA_INT;
  private static final ValueLayout.OfLong C_INT64 = ValueLayout.JAVA_LONG;
  private static final ValueLayout.OfLong C_SIZE_T;
  // AdbcPartitions and AdbcErrorDetail, in field order from arrow-adbc/adbc.h.
  private static final MemoryLayout PARTITIONS =
      MemoryLayout.structLayout(
          ValueLayout.JAVA_LONG,
          ValueLayout.ADDRESS,
          ValueLayout.ADDRESS,
          ValueLayout.ADDRESS,
          ValueLayout.ADDRESS);
  private static final MemoryLayout DETAIL =
      MemoryLayout.structLayout(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG);
  private static final MemoryLayout ERROR_LAYOUT =
      MemoryLayout.structLayout(
          ValueLayout.ADDRESS.withName("message"),
          C_INT.withName("vendor_code"),
          MemoryLayout.sequenceLayout(5, ValueLayout.JAVA_BYTE).withName("sqlstate"),
          MemoryLayout.paddingLayout(7),
          ValueLayout.ADDRESS.withName("release"),
          ValueLayout.ADDRESS.withName("private_data"),
          ValueLayout.ADDRESS.withName("private_driver"));
  private static final long ERROR_MESSAGE_OFFSET =
      ERROR_LAYOUT.byteOffset(MemoryLayout.PathElement.groupElement("message"));
  private static final long ERROR_VENDOR_OFFSET =
      ERROR_LAYOUT.byteOffset(MemoryLayout.PathElement.groupElement("vendor_code"));
  private static final long ERROR_SQLSTATE_OFFSET =
      ERROR_LAYOUT.byteOffset(MemoryLayout.PathElement.groupElement("sqlstate"));
  private static final long ERROR_RELEASE_OFFSET =
      ERROR_LAYOUT.byteOffset(MemoryLayout.PathElement.groupElement("release"));
  private static SymbolLookup lookup;
  private static String loadedManager;
  private static final ConcurrentHashMap<String, MethodHandle> FUNCTIONS =
      new ConcurrentHashMap<>();
  // ADBC_LOAD_FLAG_DEFAULT in adbc_driver_manager.h
  private static final int SEARCH_ENV = 1,
      SEARCH_USER = 2,
      SEARCH_SYSTEM = 4,
      ALLOW_RELATIVE_PATHS = 8;

  static {
    MemoryLayout sizeT = LINKER.canonicalLayouts().get("size_t");
    if (!(sizeT instanceof ValueLayout.OfLong)) {
      throw new ExceptionInInitializerError(
          "The FFM ADBC driver currently requires a 64-bit size_t ABI");
    }
    C_SIZE_T = (ValueLayout.OfLong) sizeT;
    if (ValueLayout.ADDRESS.byteSize() != 8 || ERROR_LAYOUT.byteSize() != 48) {
      throw new ExceptionInInitializerError(
          "Unsupported C ABI: expected 64-bit pointers and the ADBC 1.1 AdbcError layout");
    }
  }

  static synchronized void load(String path) throws AdbcException {
    try {
      Path explicit = path == null || path.isBlank() ? null : Path.of(path).normalize();
      if (explicit != null && !explicit.isAbsolute()) {
        throw AdbcException.invalidArgument("ffm.manager_path must be absolute");
      }
      String manager =
          explicit == null ? System.mapLibraryName("adbc_driver_manager") : explicit.toString();
      if (lookup != null) {
        if (!manager.equals(loadedManager)) {
          throw AdbcException.invalidState("Already using ADBC manager " + loadedManager);
        }
        return;
      }
      Arena lifetime = Arena.ofAuto();
      SymbolLookup candidate =
          explicit == null
              ? SymbolLookup.libraryLookup(manager, lifetime)
              : SymbolLookup.libraryLookup(explicit, lifetime);
      for (String required :
          List.of(
              "AdbcDatabaseNew",
              "AdbcDatabaseRelease",
              "AdbcDatabaseInit",
              "AdbcDriverManagerDatabaseSetLoadFlags",
              "AdbcDatabaseSetOption")) {
        if (candidate.find(required).isEmpty()) {
          throw AdbcException.invalidArgument("Missing ADBC symbol " + required + " in " + manager);
        }
      }
      loadedManager = manager;
      lookup = candidate;
    } catch (IllegalArgumentException | UnsatisfiedLinkError | IllegalCallerException e) {
      throw AdbcException.io(
              "Cannot load ADBC manager " + path + ". Check ffm.manager_path and native access.")
          .withCause(e);
    }
  }

  private NativeAdbc() {}

  static Arena newObjectArena() {
    return Arena.ofShared();
  }

  static MemorySegment newAdbcObject(Arena arena) {
    return arena
        .allocate(2 * ValueLayout.ADDRESS.byteSize(), ValueLayout.ADDRESS.byteAlignment())
        .fill((byte) 0);
  }

  static MemorySegment cString(Arena arena, String value) throws AdbcException {
    if (value == null) {
      return MemorySegment.NULL;
    }
    if (value.indexOf('\0') >= 0) throw AdbcException.invalidArgument("NUL in C string");
    return arena.allocateFrom(value);
  }

  static MemorySegment pointer(long address) {
    return address == 0 ? MemorySegment.NULL : MemorySegment.ofAddress(address);
  }

  static void databaseNew(MemorySegment database) throws AdbcException {
    status("AdbcDatabaseNew", arg(ValueLayout.ADDRESS, database));
  }

  static void setLoadFlags(MemorySegment database) throws AdbcException {
    status(
        "AdbcDriverManagerDatabaseSetLoadFlags",
        arg(ValueLayout.ADDRESS, database),
        arg(C_INT, SEARCH_ENV | SEARCH_USER | SEARCH_SYSTEM | ALLOW_RELATIVE_PATHS));
  }

  static void setAdditionalSearchPath(MemorySegment database, String path) throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      status(
          "AdbcDriverManagerDatabaseSetAdditionalSearchPathList",
          arg(ValueLayout.ADDRESS, database),
          arg(ValueLayout.ADDRESS, cString(arena, path)));
    }
  }

  static void databaseSetOption(MemorySegment database, String key, String value)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      status(
          "AdbcDatabaseSetOption",
          arg(ValueLayout.ADDRESS, database),
          arg(ValueLayout.ADDRESS, cString(arena, key)),
          arg(ValueLayout.ADDRESS, cString(arena, value)));
    }
  }

  static void databaseInit(MemorySegment database) throws AdbcException {
    status("AdbcDatabaseInit", arg(ValueLayout.ADDRESS, database));
  }

  static void databaseRelease(MemorySegment database) throws AdbcException {
    status("AdbcDatabaseRelease", arg(ValueLayout.ADDRESS, database));
  }

  static void connectionNew(MemorySegment connection) throws AdbcException {
    status("AdbcConnectionNew", arg(ValueLayout.ADDRESS, connection));
  }

  static void connectionInit(MemorySegment connection, MemorySegment database)
      throws AdbcException {
    status(
        "AdbcConnectionInit",
        arg(ValueLayout.ADDRESS, connection),
        arg(ValueLayout.ADDRESS, database));
  }

  static void connectionRelease(MemorySegment connection) throws AdbcException {
    status("AdbcConnectionRelease", arg(ValueLayout.ADDRESS, connection));
  }

  static void connectionCancel(MemorySegment connection) throws AdbcException {
    status("AdbcConnectionCancel", arg(ValueLayout.ADDRESS, connection));
  }

  static void connectionCommit(MemorySegment connection) throws AdbcException {
    status("AdbcConnectionCommit", arg(ValueLayout.ADDRESS, connection));
  }

  static void connectionRollback(MemorySegment connection) throws AdbcException {
    status("AdbcConnectionRollback", arg(ValueLayout.ADDRESS, connection));
  }

  static void statementNew(MemorySegment connection, MemorySegment statement) throws AdbcException {
    status(
        "AdbcStatementNew",
        arg(ValueLayout.ADDRESS, connection),
        arg(ValueLayout.ADDRESS, statement));
  }

  static void statementRelease(MemorySegment statement) throws AdbcException {
    status("AdbcStatementRelease", arg(ValueLayout.ADDRESS, statement));
  }

  static void statementCancel(MemorySegment statement) throws AdbcException {
    status("AdbcStatementCancel", arg(ValueLayout.ADDRESS, statement));
  }

  static void statementPrepare(MemorySegment statement) throws AdbcException {
    status("AdbcStatementPrepare", arg(ValueLayout.ADDRESS, statement));
  }

  static void statementSetSqlQuery(MemorySegment statement, String query) throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      status(
          "AdbcStatementSetSqlQuery",
          arg(ValueLayout.ADDRESS, statement),
          arg(ValueLayout.ADDRESS, cString(arena, query)));
    }
  }

  static void statementSetSubstraitPlan(MemorySegment statement, MemorySegment plan, long length)
      throws AdbcException {
    status(
        "AdbcStatementSetSubstraitPlan",
        arg(ValueLayout.ADDRESS, statement),
        arg(ValueLayout.ADDRESS, plan),
        arg(C_SIZE_T, length));
  }

  static long statementExecuteQuery(MemorySegment statement, long streamAddress)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment rowsAffected = arena.allocate(C_INT64);
      rowsAffected.set(C_INT64, 0, -1L);
      status(
          "AdbcStatementExecuteQuery",
          arg(ValueLayout.ADDRESS, statement),
          arg(ValueLayout.ADDRESS, pointer(streamAddress)),
          arg(ValueLayout.ADDRESS, rowsAffected));
      return rowsAffected.get(C_INT64, 0);
    }
  }

  static void statementExecuteSchema(MemorySegment statement, long schemaAddress)
      throws AdbcException {
    status(
        "AdbcStatementExecuteSchema",
        arg(ValueLayout.ADDRESS, statement),
        arg(ValueLayout.ADDRESS, pointer(schemaAddress)));
  }

  static void statementBind(MemorySegment statement, long arrayAddress, long schemaAddress)
      throws AdbcException {
    status(
        "AdbcStatementBind",
        arg(ValueLayout.ADDRESS, statement),
        arg(ValueLayout.ADDRESS, pointer(arrayAddress)),
        arg(ValueLayout.ADDRESS, pointer(schemaAddress)));
  }

  static void statementBindStream(MemorySegment statement, long streamAddress)
      throws AdbcException {
    status(
        "AdbcStatementBindStream",
        arg(ValueLayout.ADDRESS, statement),
        arg(ValueLayout.ADDRESS, pointer(streamAddress)));
  }

  static void statementSetOption(MemorySegment statement, String key, String value)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      status(
          "AdbcStatementSetOption",
          arg(ValueLayout.ADDRESS, statement),
          arg(ValueLayout.ADDRESS, cString(arena, key)),
          arg(ValueLayout.ADDRESS, cString(arena, value)));
    }
  }

  static void connectionSetOption(MemorySegment connection, String key, String value)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      status(
          "AdbcConnectionSetOption",
          arg(ValueLayout.ADDRESS, connection),
          arg(ValueLayout.ADDRESS, cString(arena, key)),
          arg(ValueLayout.ADDRESS, cString(arena, value)));
    }
  }

  static void setOption(String objectKind, MemorySegment object, String key, String value)
      throws AdbcException {
    switch (objectKind) {
      case "Database" -> databaseSetOption(object, key, value);
      case "Connection" -> connectionSetOption(object, key, value);
      case "Statement" -> statementSetOption(object, key, value);
      default -> throw AdbcException.invalidArgument("Unknown ADBC object kind: " + objectKind);
    }
  }

  static String getOption(String objectKind, MemorySegment object, String key)
      throws AdbcException {
    byte[] bytes = getBuffer("Adbc" + objectKind + "GetOption", object, key);
    int end = bytes.length;
    if (end > 0 && bytes[end - 1] == 0) end--;
    return new String(bytes, 0, end, StandardCharsets.UTF_8);
  }

  static long getOptionInt(String objectKind, MemorySegment object, String key)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment value = arena.allocate(C_INT64);
      status(
          "Adbc" + objectKind + "GetOptionInt",
          arg(ValueLayout.ADDRESS, object),
          arg(ValueLayout.ADDRESS, cString(arena, key)),
          arg(ValueLayout.ADDRESS, value));
      return value.get(C_INT64, 0);
    }
  }

  static double getOptionDouble(String objectKind, MemorySegment object, String key)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment value = arena.allocate(ValueLayout.JAVA_DOUBLE);
      status(
          "Adbc" + objectKind + "GetOptionDouble",
          arg(ValueLayout.ADDRESS, object),
          arg(ValueLayout.ADDRESS, cString(arena, key)),
          arg(ValueLayout.ADDRESS, value));
      return value.get(ValueLayout.JAVA_DOUBLE, 0);
    }
  }

  static byte[] getOptionBytes(String objectKind, MemorySegment object, String key)
      throws AdbcException {
    return getBuffer("Adbc" + objectKind + "GetOptionBytes", object, key);
  }

  private static byte[] getBuffer(String function, MemorySegment object, String key)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment length = arena.allocate(C_SIZE_T);
      MemorySegment cKey = cString(arena, key);
      long capacity = 256;
      for (int attempt = 0; attempt < 2; attempt++) {
        MemorySegment data = arena.allocate(capacity);
        length.set(C_SIZE_T, 0, capacity);
        status(
            function,
            arg(ValueLayout.ADDRESS, object),
            arg(ValueLayout.ADDRESS, cKey),
            arg(ValueLayout.ADDRESS, data),
            arg(ValueLayout.ADDRESS, length));
        long actual = length.get(C_SIZE_T, 0);
        if (actual < 0 || actual > Integer.MAX_VALUE) break;
        if (actual <= capacity) return data.asSlice(0, actual).toArray(ValueLayout.JAVA_BYTE);
        capacity = actual;
      }
      throw AdbcException.invalidArgument("Invalid or changing option size for " + key);
    }
  }

  static void setOptionInt(String objectKind, MemorySegment object, String key, long value)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      status(
          "Adbc" + objectKind + "SetOptionInt",
          arg(ValueLayout.ADDRESS, object),
          arg(ValueLayout.ADDRESS, cString(arena, key)),
          arg(C_INT64, value));
    }
  }

  static void setOptionDouble(String objectKind, MemorySegment object, String key, double value)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      status(
          "Adbc" + objectKind + "SetOptionDouble",
          arg(ValueLayout.ADDRESS, object),
          arg(ValueLayout.ADDRESS, cString(arena, key)),
          arg(ValueLayout.JAVA_DOUBLE, value));
    }
  }

  static void setOptionBytes(String objectKind, MemorySegment object, String key, byte[] value)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment bytes = arena.allocate(value.length, 1);
      if (value.length > 0) {
        bytes.copyFrom(MemorySegment.ofArray(value));
      }
      status(
          "Adbc" + objectKind + "SetOptionBytes",
          arg(ValueLayout.ADDRESS, object),
          arg(ValueLayout.ADDRESS, cString(arena, key)),
          arg(ValueLayout.ADDRESS, bytes),
          arg(C_SIZE_T, (long) value.length));
    }
  }

  static void connectionGetInfo(MemorySegment connection, int[] infoCodes, long streamAddress)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment codes = MemorySegment.NULL;
      long count = 0;
      if (infoCodes != null && infoCodes.length > 0) {
        codes = arena.allocate((long) infoCodes.length * C_INT.byteSize(), C_INT.byteAlignment());
        for (int i = 0; i < infoCodes.length; i++) {
          codes.setAtIndex(C_INT, i, infoCodes[i]);
        }
        count = infoCodes.length;
      }
      status(
          "AdbcConnectionGetInfo",
          arg(ValueLayout.ADDRESS, connection),
          arg(ValueLayout.ADDRESS, codes),
          arg(C_SIZE_T, count),
          arg(ValueLayout.ADDRESS, pointer(streamAddress)));
    }
  }

  static void connectionGetTableTypes(MemorySegment connection, long streamAddress)
      throws AdbcException {
    status(
        "AdbcConnectionGetTableTypes",
        arg(ValueLayout.ADDRESS, connection),
        arg(ValueLayout.ADDRESS, pointer(streamAddress)));
  }

  static void connectionGetObjects(
      MemorySegment connection,
      int depth,
      String catalog,
      String dbSchema,
      String table,
      String[] tableTypes,
      String column,
      long streamAddress)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment types = MemorySegment.NULL;
      if (tableTypes != null) {
        types =
            arena.allocate(
                (long) (tableTypes.length + 1) * ValueLayout.ADDRESS.byteSize(),
                ValueLayout.ADDRESS.byteAlignment());
        for (int i = 0; i < tableTypes.length; i++) {
          types.setAtIndex(ValueLayout.ADDRESS, i, cString(arena, tableTypes[i]));
        }
        types.setAtIndex(ValueLayout.ADDRESS, tableTypes.length, MemorySegment.NULL);
      }
      status(
          "AdbcConnectionGetObjects",
          arg(ValueLayout.ADDRESS, connection),
          arg(C_INT, depth),
          arg(ValueLayout.ADDRESS, cString(arena, catalog)),
          arg(ValueLayout.ADDRESS, cString(arena, dbSchema)),
          arg(ValueLayout.ADDRESS, cString(arena, table)),
          arg(ValueLayout.ADDRESS, types),
          arg(ValueLayout.ADDRESS, cString(arena, column)),
          arg(ValueLayout.ADDRESS, pointer(streamAddress)));
    }
  }

  static void connectionGetTableSchema(
      MemorySegment connection, String catalog, String schema, String table, long outputAddress)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      status(
          "AdbcConnectionGetTableSchema",
          arg(ValueLayout.ADDRESS, connection),
          arg(ValueLayout.ADDRESS, cString(arena, catalog)),
          arg(ValueLayout.ADDRESS, cString(arena, schema)),
          arg(ValueLayout.ADDRESS, cString(arena, table)),
          arg(ValueLayout.ADDRESS, pointer(outputAddress)));
    }
  }

  static void connectionGetStatistics(
      MemorySegment connection,
      String catalog,
      String schema,
      String table,
      boolean approximate,
      long streamAddress)
      throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      status(
          "AdbcConnectionGetStatistics",
          arg(ValueLayout.ADDRESS, connection),
          arg(ValueLayout.ADDRESS, cString(arena, catalog)),
          arg(ValueLayout.ADDRESS, cString(arena, schema)),
          arg(ValueLayout.ADDRESS, cString(arena, table)),
          arg(ValueLayout.JAVA_BYTE, (byte) (approximate ? 1 : 0)),
          arg(ValueLayout.ADDRESS, pointer(streamAddress)));
    }
  }

  static void connectionGetStatisticNames(MemorySegment connection, long streamAddress)
      throws AdbcException {
    status(
        "AdbcConnectionGetStatisticNames",
        arg(ValueLayout.ADDRESS, connection),
        arg(ValueLayout.ADDRESS, pointer(streamAddress)));
  }

  static void connectionReadPartition(
      MemorySegment connection, MemorySegment descriptor, long length, long streamAddress)
      throws AdbcException {
    status(
        "AdbcConnectionReadPartition",
        arg(ValueLayout.ADDRESS, connection),
        arg(ValueLayout.ADDRESS, descriptor),
        arg(C_SIZE_T, length),
        arg(ValueLayout.ADDRESS, pointer(streamAddress)));
  }

  static void statementGetParameterSchema(MemorySegment statement, long outputAddress)
      throws AdbcException {
    status(
        "AdbcStatementGetParameterSchema",
        arg(ValueLayout.ADDRESS, statement),
        arg(ValueLayout.ADDRESS, pointer(outputAddress)));
  }

  record Partitions(long rows, List<PartitionDescriptor> descriptors) {}

  static Partitions executePartitions(MemorySegment statement, long schema) throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment partitions = arena.allocate(PARTITIONS);
      MemorySegment rows = arena.allocateFrom(C_INT64, -1L);
      try {
        status(
            "AdbcStatementExecutePartitions",
            arg(ValueLayout.ADDRESS, statement),
            arg(ValueLayout.ADDRESS, pointer(schema)),
            arg(ValueLayout.ADDRESS, partitions),
            arg(ValueLayout.ADDRESS, rows));
        int count = Math.toIntExact(partitions.get(C_SIZE_T, 0));
        List<PartitionDescriptor> descriptors = new ArrayList<>();
        if (count > 0) {
          MemorySegment addresses = partitions.get(ValueLayout.ADDRESS, 8).reinterpret(count * 8L);
          MemorySegment lengths = partitions.get(ValueLayout.ADDRESS, 16).reinterpret(count * 8L);
          for (int i = 0; i < count; i++) {
            long length = lengths.getAtIndex(C_SIZE_T, i);
            byte[] copy =
                addresses
                    .getAtIndex(ValueLayout.ADDRESS, i)
                    .reinterpret(length)
                    .toArray(ValueLayout.JAVA_BYTE);
            descriptors.add(new PartitionDescriptor(ByteBuffer.wrap(copy)));
          }
        }
        return new Partitions(rows.get(C_INT64, 0), descriptors);
      } finally {
        release(partitions, 32);
      }
    }
  }

  private static Arg arg(MemoryLayout layout, Object value) {
    return new Arg(layout, value);
  }

  private record Arg(MemoryLayout layout, Object value) {}

  private static void status(String name, Arg... arguments) throws AdbcException {
    try (Arena arena = Arena.ofConfined()) {
      MemorySegment error = arena.allocate(ERROR_LAYOUT);
      error.set(C_INT, ERROR_VENDOR_OFFSET, Integer.MIN_VALUE); // ADBC_ERROR_INIT
      List<MemoryLayout> layouts = new ArrayList<>(arguments.length + 1);
      List<Object> values = new ArrayList<>(arguments.length + 1);
      for (Arg argument : arguments) {
        layouts.add(argument.layout());
        values.add(argument.value());
      }
      layouts.add(ValueLayout.ADDRESS);
      values.add(error);
      FunctionDescriptor descriptor =
          FunctionDescriptor.of(C_STATUS, layouts.toArray(MemoryLayout[]::new));
      byte code = ((Number) invoke(name, descriptor, values)).byteValue();
      if (code == 0) {
        return;
      }
      try {
        MemorySegment messagePointer = error.get(ValueLayout.ADDRESS, ERROR_MESSAGE_OFFSET);
        String message =
            messagePointer.equals(MemorySegment.NULL)
                ? name + " failed"
                : messagePointer.reinterpret(Long.MAX_VALUE).getString(0);
        String sqlState = readSqlState(error);
        int vendorCode = error.get(C_INT, ERROR_VENDOR_OFFSET);
        AdbcStatusCode javaCode =
            code > 0 && code <= AdbcStatusCode.values().length
                ? AdbcStatusCode.values()[code - 1]
                : AdbcStatusCode.UNKNOWN;
        AdbcException failure = new AdbcException(message, null, javaCode, sqlState, vendorCode);
        if (vendorCode == Integer.MIN_VALUE && lookup.find("AdbcErrorGetDetailCount").isPresent()) {
          try {
            failure = failure.withDetails(details(arena, error));
          } catch (Throwable secondary) {
            failure.addSuppressed(secondary);
          }
        }
        throw failure;
      } finally {
        release(error, ERROR_RELEASE_OFFSET);
      }
    } catch (AdbcException e) {
      throw e;
    } catch (Throwable e) {
      throw AdbcException.internal("Failed to call ADBC function " + name).withCause(e);
    }
  }

  private static List<ErrorDetail> details(Arena arena, MemorySegment error) throws Throwable {
    int count =
        (int)
            invoke(
                "AdbcErrorGetDetailCount",
                FunctionDescriptor.of(C_INT, ValueLayout.ADDRESS),
                error);
    List<ErrorDetail> result = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      MemorySegment detail =
          (MemorySegment)
              invoke(
                  "AdbcErrorGetDetail",
                  FunctionDescriptor.of(DETAIL, ValueLayout.ADDRESS, C_INT),
                  arena,
                  error,
                  i);
      MemorySegment key = detail.get(ValueLayout.ADDRESS, 0);
      if (key.address() != 0) {
        long size = detail.get(C_SIZE_T, 16);
        byte[] bytes =
            detail.get(ValueLayout.ADDRESS, 8).reinterpret(size).toArray(ValueLayout.JAVA_BYTE);
        result.add(new ErrorDetail(key.reinterpret(Long.MAX_VALUE).getString(0), bytes));
      }
    }
    return result;
  }

  private static String readSqlState(MemorySegment error) {
    byte[] bytes = error.asSlice(ERROR_SQLSTATE_OFFSET, 5).toArray(ValueLayout.JAVA_BYTE);
    int length = 0;
    while (length < bytes.length && bytes[length] != 0) {
      length++;
    }
    return length == 0 ? null : new String(bytes, 0, length, StandardCharsets.US_ASCII);
  }

  private static void release(MemorySegment object, long offset) throws AdbcException {
    MemorySegment callback = object.get(ValueLayout.ADDRESS, offset);
    if (callback.address() != 0) {
      try {
        LINKER
            .downcallHandle(callback, FunctionDescriptor.ofVoid(ValueLayout.ADDRESS))
            .invokeExact(object);
      } catch (Throwable e) {
        throw AdbcException.internal("Failed to release ADBC data").withCause(e);
      }
    }
  }

  private static Object invoke(String name, FunctionDescriptor descriptor, List<Object> arguments)
      throws Throwable {
    MethodHandle handle = FUNCTIONS.get(name);
    if (handle == null) {
      MemorySegment address =
          lookup
              .find(name)
              .orElseThrow(() -> AdbcException.notImplemented("Missing ADBC symbol: " + name));
      handle =
          FUNCTIONS.computeIfAbsent(name, ignored -> LINKER.downcallHandle(address, descriptor));
    }
    return handle.invokeWithArguments(arguments);
  }

  private static Object invoke(String name, FunctionDescriptor descriptor, Object... arguments)
      throws Throwable {
    return invoke(name, descriptor, List.of(arguments));
  }
}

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

package org.apache.arrow.adbc.driver.ffm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.adbc.core.AdbcConnection;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.AdbcStatusCode;
import org.apache.arrow.adbc.core.BulkIngestMode;
import org.apache.arrow.adbc.core.IngestOption;
import org.apache.arrow.adbc.core.TypedKey;
import org.apache.arrow.adbc.drivermanager.AdbcDriverManager;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.util.Text;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

@EnabledIfSystemProperty(named = "adbc.sqlite.path", matches = ".+")
class FfmSqliteLifecycleTest {
  @Test
  void closeReadersIndependently() throws Exception {
    try (var allocator = new RootAllocator();
        var db = new FfmSqliteQuirks().initDatabase(allocator);
        var connection = db.connect();
        var first = connection.getTableTypes();
        var second = connection.getTableTypes()) {
      first.close();
      first.close();
      assertThatExceptionOfType(java.io.IOException.class)
          .as("A closed reader stays closed while a sibling is open")
          .isThrownBy(first::loadNextBatch)
          .withMessageContaining("closed");
      assertThat(second.loadNextBatch()).as("Sibling reader remains usable").isTrue();
    }
  }

  @Test
  void replacingBoundReadersReleasesThem() throws Exception {
    try (var allocator = new RootAllocator();
        var db = new FfmSqliteQuirks().initDatabase(allocator);
        var connection = db.connect();
        var statement = connection.createStatement();
        var first = connection.getTableTypes();
        var second = connection.getTableTypes();
        var root = VectorSchemaRoot.of()) {
      statement.bind(first);
      statement.bind(second);
      assertThatExceptionOfType(java.io.IOException.class)
          .as("Replaced stream released")
          .isThrownBy(first::loadNextBatch)
          .withMessageContaining("closed");
      statement.bind(root);
      assertThatExceptionOfType(java.io.IOException.class)
          .as("Batch replaces stream")
          .isThrownBy(second::loadNextBatch)
          .withMessageContaining("closed");
    }
  }

  @Test
  void readerCleanupRunsOnce() throws Exception {
    try (var allocator = new RootAllocator();
        var db = new FfmSqliteQuirks().initDatabase(allocator);
        var connection = db.connect()) {
      var removals = new java.util.ArrayList<ArrowReader>();
      var releases = new java.util.concurrent.atomic.AtomicInteger();
      var reader =
          new FfmReader(
              allocator, connection.getTableTypes(), removals::add, releases::incrementAndGet);
      reader.close();
      reader.close();
      assertThat(removals).as("Exactly one reader removal").containsExactly(reader);
      assertThat(releases.get()).as("Exactly one cleanup callback").isOne();
    }
  }

  @Test
  void bindStreamAndReadMultipleBatches() throws Exception {
    try (var allocator = new RootAllocator();
        var db = new FfmSqliteQuirks().initDatabase(allocator);
        var connection = db.connect();
        var source = connection.createStatement()) {
      source.setSqlQuery(
          "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<4096) SELECT n"
              + " FROM seq");
      try (var result = source.executeQuery();
          var target =
              connection.bulkIngest(
                  "numbers",
                  BulkIngestMode.CREATE,
                  IngestOption.NOT_TEMPORARY,
                  IngestOption.targetNamespace(null, null))) {
        target.bind(result.getReader());
        assertThat(target.executeUpdate().getAffectedRows())
            .as("Rows ingested from bound stream")
            .isEqualTo(4096);
      }
      source.setSqlQuery("SELECT n FROM numbers");
      var batchSize = new TypedKey<>("adbc.sqlite.query.batch_rows", Long.class);
      source.setOption(batchSize, 512L);
      assertThat(source.getOption(batchSize)).as("Long option round trip").isEqualTo(512L);
      assertThat(source.getOption(new TypedKey<>(batchSize.getKey(), Integer.class)))
          .as("Integer option conversion")
          .isEqualTo(512);
      try (var result = source.executeQuery()) {
        int rows = 0;
        int batches = 0;
        while (result.getReader().loadNextBatch()) {
          rows += result.getReader().getVectorSchemaRoot().getRowCount();
          batches++;
        }
        assertThat(rows).as("Rows read back from SQLite").isEqualTo(4096);
        assertThat(batches).as("Batch count").isEqualTo(8);
      }
    }
  }

  @Test
  void cancelBypassesExecutionMonitor() throws Exception {
    try (var allocator = new RootAllocator();
        var db = new FfmSqliteQuirks().initDatabase(allocator);
        var connection = db.connect();
        var statement = connection.createStatement();
        var executor = Executors.newSingleThreadExecutor()) {
      // Simulate the monitor held during executeQuery. SQLite reports unsupported
      // cancellation, but the call must reach the driver without waiting for it.
      synchronized (statement) {
        var cancellation =
            executor.submit(
                () -> {
                  assertThatExceptionOfType(AdbcException.class)
                      .as("SQLite statement cancellation")
                      .isThrownBy(statement::cancel)
                      .extracting(AdbcException::getStatus)
                      .as("Unsupported cancellation status")
                      .isEqualTo(AdbcStatusCode.NOT_IMPLEMENTED);
                });
        cancellation.get(5, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  void errorsAndRepeatedQueries() throws Exception {
    try (var allocator = new RootAllocator();
        var db =
            AdbcDriverManager.getInstance()
                .connect(
                    FfmDriverFactory.class.getName(),
                    allocator,
                    Map.of(FfmDriver.PARAM_DRIVER, System.getProperty("adbc.sqlite.path")));
        var connection = db.connect()) {
      try (var invalid = connection.createStatement()) {
        assertThatExceptionOfType(AdbcException.class)
            .as("SQL error preserves the missing table name")
            .isThrownBy(
                () -> {
                  invalid.setSqlQuery("SELECT * FROM ffm_missing");
                  invalid.executeQuery();
                })
            .withMessageContaining("ffm_missing");
      }
      try (var statement = connection.createStatement()) {
        statement.setSqlQuery("SELECT 42, NULL, 'café' UNION ALL SELECT 7, NULL, 'other'");
        for (int i = 0; i < 50; i++) {
          try (var result = statement.executeQuery()) {
            var reader = result.getReader();
            if (i % 2 == 0) continue;
            assertThat(reader.loadNextBatch()).as("First result batch").isTrue();
            var root = reader.getVectorSchemaRoot();
            assertThat(root.getFieldVectors())
                .as("First row in iteration %d", i)
                .extracting(vector -> vector.getObject(0))
                .containsExactly(42L, null, new Text("café"));
          }
        }
      }
    }
  }

  @Test
  void closeParentsWithLiveResults() throws Exception {
    try (var allocator = new RootAllocator();
        var db = new FfmSqliteQuirks().initDatabase(allocator)) {
      var connection = db.connect();
      var statement = connection.createStatement();
      statement.setSqlQuery("CREATE TABLE sample (id INTEGER)");
      statement.executeUpdate();
      assertThat(connection.getTableSchema(null, null, "sample").getFields())
          .as("Sample table column count")
          .hasSize(1);
      try (var objects =
          connection.getObjects(
              AdbcConnection.GetObjectsDepth.ALL, null, null, "sample", null, null)) {
        assertThat(objects.loadNextBatch()).as("Object metadata batch").isTrue();
      }
      var info = connection.getInfo();
      assertThat(info.loadNextBatch()).as("Driver info batch").isTrue();
      statement.setSqlQuery("SELECT 1");
      var result = statement.executeQuery();
      db.close();
      assertThatExceptionOfType(java.io.IOException.class)
          .as("Statement reader closed by database")
          .isThrownBy(result.getReader()::loadNextBatch)
          .withMessageContaining("closed");
      assertThatExceptionOfType(java.io.IOException.class)
          .as("Metadata reader closed by database")
          .isThrownBy(info::getVectorSchemaRoot)
          .withMessageContaining("closed");
      result.close();
      info.close();
      statement.close();
      connection.close();
    }
  }

  @TestFactory
  List<DynamicTest> operationsAfterParentClose() throws Exception {
    try (var allocator = new RootAllocator();
        var db = new FfmSqliteQuirks().initDatabase(allocator)) {
      var connection = db.connect();
      var statement = connection.createStatement();
      // The factory closes the database before JUnit invokes any of these operations.
      return List.of(
          closedOperation("execute after parent close", statement::executeQuery),
          closedOperation("prepare after parent close", statement::prepare),
          closedOperation("cancel after parent close", statement::cancel),
          closedOperation("SQL after parent close", () -> statement.setSqlQuery("SELECT 1")),
          closedOperation("metadata after parent close", connection::getInfo),
          closedOperation("catalog after parent close", connection::getCurrentCatalog),
          closedOperation("schema after parent close", connection::getCurrentDbSchema),
          closedOperation("table types after parent close", connection::getTableTypes),
          closedOperation(
              "table schema after parent close",
              () -> connection.getTableSchema(null, null, "sample")),
          closedOperation("transaction state after parent close", connection::getAutoCommit),
          closedOperation("isolation after parent close", connection::getIsolationLevel),
          closedOperation("read only after parent close", connection::getReadOnly),
          closedOperation("commit after parent close", connection::commit),
          closedOperation("rollback after parent close", connection::rollback),
          closedOperation("new connection after database close", db::connect),
          closedOperation("new statement after parent close", connection::createStatement),
          closedOperation(
              "change auto commit after parent close", () -> connection.setAutoCommit(true)),
          closedOperation("update after parent close", statement::executeUpdate),
          closedOperation("parameter schema after parent close", statement::getParameterSchema),
          closedOperation(
              "bind stream after parent close", () -> statement.bind((ArrowReader) null)),
          closedOperation(
              "bind root after parent close", () -> statement.bind((VectorSchemaRoot) null)),
          closedOperation(
              "set option after parent close",
              () -> statement.setOption(new TypedKey<>("key", String.class), "value")),
          closedOperation(
              "get option after parent close",
              () -> statement.getOption(new TypedKey<>("key", String.class))));
    }
  }

  private static DynamicTest closedOperation(
      String description, org.assertj.core.api.ThrowableAssert.ThrowingCallable operation) {
    return DynamicTest.dynamicTest(
        description,
        () ->
            assertThatExceptionOfType(AdbcException.class)
                .as(description)
                .isThrownBy(operation)
                .extracting(AdbcException::getStatus)
                .as(description + " status")
                .isEqualTo(AdbcStatusCode.INVALID_STATE));
  }
}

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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.adbc.core.AdbcConnection;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.AdbcStatusCode;
import org.apache.arrow.adbc.core.BulkIngestMode;
import org.apache.arrow.adbc.drivermanager.AdbcDriverManager;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

@EnabledIfSystemProperty(named = "adbc.sqlite.path", matches = ".+")
class FfmSqliteLifecycleTest {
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
          var target = connection.bulkIngest("numbers", BulkIngestMode.CREATE)) {
        target.bind(result.getReader());
        assertThat(target.executeUpdate().getAffectedRows()).isEqualTo(4096);
      }
      source.setSqlQuery("SELECT n FROM numbers");
      try (var result = source.executeQuery()) {
        int rows = 0;
        int batches = 0;
        while (result.getReader().loadNextBatch()) {
          rows += result.getReader().getVectorSchemaRoot().getRowCount();
          batches++;
        }
        assertThat(rows).isEqualTo(4096);
        assertThat(batches).isGreaterThan(1);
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
        var status =
            executor.submit(() -> assertThrows(AdbcException.class, statement::cancel).getStatus());
        assertThat(status.get(5, TimeUnit.SECONDS)).isEqualTo(AdbcStatusCode.NOT_IMPLEMENTED);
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
        var failure =
            assertThrows(
                AdbcException.class,
                () -> {
                  invalid.setSqlQuery("SELECT * FROM ffm_missing");
                  invalid.executeQuery();
                });
        assertThat(failure.getMessage()).contains("ffm_missing");
      }
      try (var statement = connection.createStatement()) {
        statement.setSqlQuery("SELECT 42, NULL, 'café' UNION ALL SELECT 7, NULL, 'other'");
        for (int i = 0; i < 50; i++) {
          try (var result = statement.executeQuery()) {
            var reader = result.getReader();
            if (i % 2 == 0) continue;
            assertThat(reader.loadNextBatch()).isTrue();
            var root = reader.getVectorSchemaRoot();
            assertThat(root.getVector(0).getObject(0)).isEqualTo(42L);
            assertThat(root.getVector(1).isNull(0)).isTrue();
            assertThat(root.getVector(2).getObject(0).toString()).isEqualTo("café");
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
      assertThat(connection.getTableSchema(null, null, "sample").getFields()).hasSize(1);
      try (var objects =
          connection.getObjects(
              AdbcConnection.GetObjectsDepth.ALL, null, null, "sample", null, null)) {
        assertThat(objects.loadNextBatch()).isTrue();
      }
      var info = connection.getInfo();
      assertThat(info.loadNextBatch()).isTrue();
      statement.setSqlQuery("SELECT 1");
      var result = statement.executeQuery();
      db.close();
      result.close();
      info.close();
      statement.close();
      connection.close();
      assertThat(assertThrows(AdbcException.class, statement::executeQuery).getStatus())
          .isEqualTo(AdbcStatusCode.INVALID_STATE);
    }
  }
}

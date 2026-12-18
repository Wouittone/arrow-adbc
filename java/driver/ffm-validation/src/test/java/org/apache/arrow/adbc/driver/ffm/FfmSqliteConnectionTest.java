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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.AdbcStatusCode;
import org.apache.arrow.adbc.driver.testsuite.AbstractConnectionTest;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

@org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "adbc.sqlite.path", matches = ".+")
public class FfmSqliteConnectionTest extends AbstractConnectionTest {
  @BeforeAll
  static void beforeAll() {
    quirks = new FfmSqliteQuirks();
  }

  @Test
  @Override
  protected void currentCatalog() throws Exception {
    // SQLite reports the namespace but does not support switching it.
    assertThat(connection.getCurrentCatalog()).as("SQLite catalog").isEqualTo("main");
    assertThat(connection.getCurrentDbSchema()).as("SQLite schema").isEmpty();
  }

  @Test
  @Override
  protected void readOnly() {
    assertThatExceptionOfType(AdbcException.class)
        .as("SQLite getReadOnly option")
        .isThrownBy(connection::getReadOnly)
        .extracting(AdbcException::getStatus)
        .as("Missing option status")
        .isEqualTo(AdbcStatusCode.NOT_FOUND);
  }

  @Test
  @Override
  protected void isolationLevel() {
    assertThatExceptionOfType(AdbcException.class)
        .as("SQLite getIsolationLevel option")
        .isThrownBy(connection::getIsolationLevel)
        .extracting(AdbcException::getStatus)
        .as("Missing option status")
        .isEqualTo(AdbcStatusCode.NOT_FOUND);
  }
}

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

import java.lang.foreign.Arena;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.ServiceLoader;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.AdbcStatusCode;
import org.apache.arrow.adbc.drivermanager.AdbcDriverFactory;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

class FfmDriverTest {
  @Test
  void discoverAndValidateBeforeLoading() {
    var provider =
        ServiceLoader.load(AdbcDriverFactory.class).stream()
            .filter(p -> p.type() == FfmDriverFactory.class)
            .findFirst()
            .orElseThrow();
    try (var allocator = new RootAllocator()) {
      var driver = provider.get().getDriver(allocator);
      assertThat(
              assertThrows(AdbcException.class, () -> driver.open(Map.of("driver", 1))).getStatus())
          .isEqualTo(AdbcStatusCode.INVALID_ARGUMENT);
      assertThat(
              assertThrows(
                      AdbcException.class,
                      () -> driver.open(Map.of(FfmDriver.PARAM_MANAGER_PATH, "relative")))
                  .getMessage())
          .contains("absolute");
    }
  }

  @Test
  @EnabledIfSystemProperty(named = "adbc.fixture.path", matches = ".+")
  void copyBeforeRelease() throws Exception {
    String path = System.getProperty("adbc.fixture.path");
    assertThat(
            assertThrows(AdbcException.class, () -> NativeAdbc.load(path + ".missing")).getCause())
        .isNotNull();
    NativeAdbc.load(path);
    assertThat(
            assertThrows(AdbcException.class, () -> NativeAdbc.load(path + ".other")).getStatus())
        .isEqualTo(AdbcStatusCode.INVALID_STATE);
    try (var arena = Arena.ofConfined()) {
      var database = NativeAdbc.newAdbcObject(arena);
      NativeAdbc.databaseNew(database);
      var failure = assertThrows(AdbcException.class, () -> NativeAdbc.databaseInit(database));
      assertThat(failure.getMessage()).isEqualTo("fixture error");
      assertThat(failure.getSqlState()).isEqualTo("HY000");
      assertThat(failure.getStatus()).isEqualTo(AdbcStatusCode.INVALID_ARGUMENT);
      assertThat(failure.getDetails())
          .singleElement()
          .satisfies(
              detail -> {
                assertThat(detail.getKey()).isEqualTo("binary");
                assertThat((byte[]) detail.getValue()).containsExactly(42, 0, 7);
              });
      var result = NativeAdbc.executePartitions(NativeAdbc.newAdbcObject(arena), 0);
      assertThat(result.rows()).isEqualTo(17);
      assertThat(result.descriptors().getFirst().getDescriptor())
          .isEqualTo(ByteBuffer.wrap(new byte[] {42, 0, 7}));
      // The fixture verifies both callback counts on release.
      NativeAdbc.databaseRelease(database);
    }
  }
}

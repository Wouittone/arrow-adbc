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
import static org.assertj.core.api.InstanceOfAssertFactories.BYTE_ARRAY;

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
  void cleanupPreservesTheOriginalFailure() {
    var events = new java.util.ArrayList<String>();
    var failure = new IllegalStateException("initialization");
    var releaseFailure = AdbcException.internal("release");
    assertThatExceptionOfType(IllegalStateException.class)
        .as("Unchecked initialization failure")
        .isThrownBy(
            () -> {
              try (var cleanup = new FfmCleanup(() -> events.add("arena"))) {
                cleanup.releaseFirst(
                    () -> {
                      events.add("handle");
                      throw releaseFailure;
                    });
                throw failure;
              }
            })
        .isSameAs(failure);
    assertThat(failure.getSuppressed())
        .as("Secondary release failure")
        .containsExactly(releaseFailure);
    assertThat(events).as("Arena outlives native release").containsExactly("handle", "arena");
  }

  @Test
  void nativeAccessIsScopedToTheDriverModule() {
    var module = NativeAdbc.class.getModule();
    assertThat(module.getName()).as("FFM module").isEqualTo("org.apache.arrow.adbc.driver.ffm");
    assertThat(module.isNativeAccessEnabled()).as("Driver native access").isTrue();
    assertThat(module.getClassLoader().getUnnamedModule().isNativeAccessEnabled())
        .as("Classpath native access")
        .isFalse();
  }

  @Test
  void discoverAndValidateBeforeLoading() {
    var provider =
        ServiceLoader.load(AdbcDriverFactory.class).stream()
            .filter(p -> p.type() == FfmDriverFactory.class)
            .findFirst()
            .orElseThrow();
    try (var allocator = new RootAllocator()) {
      var driver = provider.get().getDriver(allocator);
      assertThatExceptionOfType(AdbcException.class)
          .as("Non-string database parameters")
          .isThrownBy(() -> driver.open(Map.of("driver", 1)))
          .extracting(AdbcException::getStatus)
          .as("Invalid driver parameter status")
          .isEqualTo(AdbcStatusCode.INVALID_ARGUMENT);
      assertThatExceptionOfType(AdbcException.class)
          .as("Relative manager library path")
          .isThrownBy(() -> driver.open(Map.of(FfmDriver.PARAM_MANAGER_PATH, "relative")))
          .withMessageContaining("absolute");
    }
  }

  @Test
  @EnabledIfSystemProperty(named = "adbc.fixture.path", matches = ".+")
  void copyBeforeRelease() throws Exception {
    String path = System.getProperty("adbc.fixture.path");
    assertThatExceptionOfType(AdbcException.class)
        .as("Missing manager preserves the loader error")
        .isThrownBy(() -> NativeAdbc.load(path + ".missing"))
        .withCauseInstanceOf(IllegalArgumentException.class);
    NativeAdbc.load(path);
    assertThatExceptionOfType(AdbcException.class)
        .as("Conflicting manager path")
        .isThrownBy(() -> NativeAdbc.load(path + ".other"))
        .extracting(AdbcException::getStatus)
        .as("Manager cannot be replaced")
        .isEqualTo(AdbcStatusCode.INVALID_STATE);
    try (var arena = Arena.ofConfined()) {
      var database = NativeAdbc.newAdbcObject(arena);
      NativeAdbc.databaseNew(database);
      assertThatExceptionOfType(AdbcException.class)
          .as("Native database initialization error")
          .isThrownBy(() -> NativeAdbc.databaseInit(database))
          .withMessage("fixture error")
          .satisfies(
              failure ->
                  assertThat(failure.getSqlState()).as("Five-byte SQLSTATE").isEqualTo("HY000"),
              failure ->
                  assertThat(failure.getStatus())
                      .as("ADBC status mapping")
                      .isEqualTo(AdbcStatusCode.INVALID_ARGUMENT),
              failure ->
                  assertThat(failure.getDetails())
                      .as("Native error details")
                      .singleElement()
                      .satisfies(
                          detail ->
                              assertThat(detail.getKey()).as("Detail key").isEqualTo("binary"),
                          detail ->
                              assertThat(detail.getValue())
                                  .as("Binary detail copied before release")
                                  .asInstanceOf(BYTE_ARRAY)
                                  .containsExactly(42, 0, 7)));
      var result = NativeAdbc.executePartitions(NativeAdbc.newAdbcObject(arena), 0);
      assertThat(result.rows()).as("Partition row count").isEqualTo(17);
      assertThat(result.descriptors())
          .as("Returned partitions")
          .singleElement()
          .extracting(p -> p.getDescriptor())
          .as("Descriptor copied before release")
          .isEqualTo(ByteBuffer.wrap(new byte[] {42, 0, 7}));
      // The fixture verifies both callback counts on release.
      NativeAdbc.databaseRelease(database);
    }
  }
}

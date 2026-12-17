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

import org.apache.arrow.adbc.core.AdbcException;

/** Roll back partially initialized resources unless ownership passes to the caller. */
final class FfmCleanup implements AutoCloseable {
  @FunctionalInterface
  interface Action {
    void run() throws AdbcException;
  }

  private Action cleanup;

  FfmCleanup(Action cleanup) {
    this.cleanup = cleanup;
  }

  /** Release a successfully created native handle before closing its backing arena. */
  void releaseFirst(Action release) {
    Action previous = cleanup;
    cleanup =
        () -> {
          try {
            release.run();
          } finally {
            previous.run();
          }
        };
  }

  <T> T transfer(T owner) {
    cleanup = null;
    return owner;
  }

  @Override
  public void close() throws AdbcException {
    if (cleanup != null) cleanup.run();
  }
}

<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# ADBC Java FFM driver

This experimental provider calls the shared ADBC driver manager through
the Java 25 Foreign Function and Memory API. It supports 64-bit platforms.
The JAR contains no ADBC JNI wrapper. Arrow Java still uses its C Data
bridge and requires a memory implementation such as `arrow-memory-netty`.

## Build and run

From the repository root with JDK 25, install the snapshot locally.

```sh
mvn -f java/pom.xml -Pffm -pl :adbc-driver-ffm -am install
```

Add `org.apache.arrow.adbc:adbc-driver-ffm` at the version built above and
`org.apache.arrow:arrow-memory-netty` at the Arrow version in
[the parent POM](../../pom.xml) to your application. To grant native access
only to the FFM provider, put its JAR on the module path. Keep the application
and remaining dependencies on the classpath and launch with these options.

```sh
java --module-path "$FFM_JAR" --add-modules=org.apache.arrow.adbc.driver.ffm \
  --enable-native-access=org.apache.arrow.adbc.driver.ffm \
  --sun-misc-unsafe-memory-access=allow \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  -Darrow.adbc.driver.ffm.manager.path="$MANAGER" -cp "$CLASSPATH" Example "$SQLITE"
```

The package opening allows Arrow memory to access NIO buffers. The Unsafe
flag supports the Netty allocator on JDK 25. The native access grant covers
only the FFM driver, so Arrow Java 19's separate C Data JNI loader still
emits a warning when it loads its native library from the classpath.

Install the shared driver manager and a native driver separately. Supply
the manager path with `-Darrow.adbc.driver.ffm.manager.path=/absolute/path`
and pass the native driver's absolute path as the program argument.
This example imports only shared APIs. It works with either the JNI or
FFM artifact as the sole native provider at runtime.

```java
import java.util.Map;
import org.apache.arrow.adbc.drivermanager.AdbcDriverManager;
import org.apache.arrow.adbc.drivermanager.AdbcNativeDriverFactory;
import org.apache.arrow.memory.RootAllocator;

class Example {
  public static void main(String[] args) throws Exception {
    var driverManager = AdbcDriverManager.getInstance();
    var options = Map.<String, Object>of(AdbcNativeDriverFactory.PARAM_DRIVER, args[0]);
    try (var allocator = new RootAllocator();
         var db = driverManager.connectNative(allocator, options);
         var connection = db.connect();
         var statement = connection.createStatement()) {
      statement.setSqlQuery("SELECT 42");
      try (var result = statement.executeQuery()) {
        var reader = result.getReader();
        while (reader.loadNextBatch()) {
          System.out.println(reader.getVectorSchemaRoot().contentToTSVString());
        }
      }
    }
  }
}
```

The manager path defaults to the `arrow.adbc.driver.ffm.manager.path`
system property, then the platform library name for `adbc_driver_manager`.
Use the same manager for every open in a class loader. Only load trusted
native libraries and manifests. The driver can also be a manifest name.
Set `ffm.additional_manifest_search_path` for additional search directories.
Use string database parameters, including `uri` for drivers that accept it.

To migrate, use the common `driver` parameter instead of `jni.driver`.
Applications using `connectNative` can change the runtime dependency without
changing the application code. If both providers are installed, select one
explicitly with `connect` and its factory name. This avoids relying on
service discovery order.
The original JNI provider remains supported. Close readers before reusing
their statement. Closing a parent also closes its outstanding children.

## Native validation

Build the test fixture with CMake and a C11 compiler.

```sh
cmake -S java/driver/ffm/src/test/c -B build/fixture
cmake --build build/fixture --config Release
mvn -f java/pom.xml -Pffm -pl :adbc-driver-ffm-validation -am verify \
  -Darrow.adbc.driver.ffm.manager.path="$MANAGER" \
  -Dadbc.sqlite.path="$SQLITE" -Dadbc.fixture.path="$FIXTURE"
```

Set the three variables to absolute shared library paths. The fixture runs
in the driver's test JVM. SQLite runs in the separate validation module.
Omitting a test library property skips its corresponding tests. See the
[Java workflow](../../../.github/workflows/java.yml) for native builds and
the [implementation plan](IMPLEMENTATION_PLAN.md) for release criteria.

## Mutation testing

Use `-Pffm,ffm-pitest` in the verification command above to run PIT against
the Java provider classes with the SQLite tests. Use a disposable SQLite
database. The report is in `java/driver/ffm-validation/target/pit-reports`.
PIT excludes the low-level `NativeAdbc` bindings and calls into them because
mutating native allocation or pointer handling can crash the JVM. The C
fixture checks ABI layout and ownership separately. The profile requires
at least 55% line coverage and 85% test strength among covered mutations. Check uncovered code
and surviving mutations separately in the report.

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
[the parent POM](../../pom.xml) to your application. For a classpath launch,
pass `--enable-native-access=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED`.
Arrow Java 19 can also emit Unsafe warnings on JDK 25.

Install the shared driver manager and a native driver separately. The
example takes their absolute paths as its first and second arguments.

```java
import java.util.Map;
import org.apache.arrow.adbc.driver.ffm.FfmDriver;
import org.apache.arrow.adbc.driver.ffm.FfmDriverFactory;
import org.apache.arrow.adbc.drivermanager.AdbcDriverManager;
import org.apache.arrow.memory.RootAllocator;

class Example {
  public static void main(String[] args) throws Exception {
    var options = Map.<String, Object>of(
        FfmDriver.PARAM_MANAGER_PATH, args[0], FfmDriver.PARAM_DRIVER, args[1]);
    try (var allocator = new RootAllocator();
         var db = AdbcDriverManager.getInstance().connect(
             FfmDriverFactory.class.getName(), allocator, options);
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

For an existing JNI application, change the provider to `FfmDriverFactory`,
replace `jni.driver` with `driver` and supply the shared manager separately.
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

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
# Java FFM driver implementation plan

**Status** — Proposal for [ADBC #5071](https://github.com/apache/arrow-adbc/issues/5071).
No release or JNI retirement date has been agreed.

Publish `org.apache.arrow.adbc:adbc-driver-ffm` as an opt-in JDK 22+
artifact. The first milestone is a SQLite query from a standalone Maven
consumer using an installed shared ADBC driver manager and no ADBC JNI
wrapper. Keep the existing Java 11 baseline for shared modules.

The practical benefit is that a deployment with a compatible manager and
driver can use the same Java artifact across supported platforms. Today's
[JNI build](../jni/CMakeLists.txt) links the manager statically. Users of
the bundled JNI library may therefore have an extra installation step.
Measure that tradeoff before recommending migration.

## Starting point

The fork already has a [prototype](src/main/java/org/apache/arrow/adbc/driver/ffm/)
and a service provider declaration. It has no module POM or validation suite.
Treat its signatures and ownership assumptions as unverified. In particular,
the prototype sets a process-wide property during database open, resolves
the manager once in a static initializer, assumes a 64-bit ABI and delegates
Arrow exchange to `org.apache.arrow.c.Data`.

The first release can continue using Arrow Java's existing memory and C Data
implementations. It will still depend on native code and may still use JNI
and `sun.misc.Unsafe`. Track [Arrow Java #163](https://github.com/apache/arrow-java/issues/163)
and an FFM implementation of the Arrow C Data Interface separately. Do not
duplicate either in this driver or claim an end-to-end JNI-free stack.

## 1. Make the artifact independently buildable

- Add an explicit `ffm` profile in the [Java reactor](../../pom.xml). Include
  the driver and, once ready, a separate non-published validation module.
  Manage the driver version alongside JNI. Set compiler release 22 only for
  FFM modules and fail early with a clear message on older build JDKs.
- Follow the JNI module's dependency scopes for ADBC core, Java driver
  manager, Arrow vectors, memory and C Data. Keep JNI driver classes and
  platform binaries out of the artifact. Include the service descriptor,
  license, notice, sources and Javadoc.
- Verify discovery by the fully qualified `FfmDriverFactory` class name.
  Listing providers must work without loading a native manager. Test with
  both artifacts present and require explicit selection of the provider.

**Exit criterion** — Build with JDK 22 and 25 without preview features.
Inspect the published POM and JAR in a local Maven repository. Confirm
default and JNI-only builds on older supported JDKs still exclude FFM.

## 2. Establish the native contract

- Resolve the manager lazily on first use. Prefer an explicit absolute
  `ffm.manager_path`, then the startup property
  `arrow.adbc.driver.ffm.manager.path`, then the platform library name.
  Never mutate system properties from a connection. Scope symbol lookup
  to the chosen library and retain it while any handle or callback is live.
  Reject conflicting paths explicitly if only one manager is supported.
- Keep manager selection separate from native driver selection via
  `driver` and manifest search paths. Match JNI's loading policy and
  replace numeric flags with named values from the manager header.
- Audit every downcall against the repository's ADBC and manager headers.
  Record required symbols and the oldest verified manager release. Resolve
  optional functions on demand and map absence to the appropriate ADBC
  status. Preserve loader causes and identify missing symbols.
- Start with 64-bit targets. Compare structure sizes, alignment, offsets,
  integer widths and calling signatures with a small test-only C probe on
  each supported ABI. Include Windows LLP64 and Unix LP64. Reject unknown
  layouts before the first call. Cache validated method handles. Evaluate
  header generation only if it reduces the ongoing review burden.
- Validate error initialization and version negotiation, copy message,
  SQLSTATE, vendor code and available details before calling the native
  release callback exactly once. Preserve the original failure on cleanup.

**Exit criterion** — An isolated JVM opens SQLite, executes a scalar query,
reads the result and closes cleanly. Missing libraries, incompatible managers
and invalid SQL produce actionable errors without poisoning provider discovery.

## 3. Prove ownership and lifecycle correctness

Write an ownership table for each native object before expanding coverage.
For each operation record who allocates, when ownership moves, who releases
on failure and which parent must remain alive.

- Use call-scoped arenas only for temporary inputs. Keep database,
  connection, statement and result storage valid through native release.
  Match JNI's parent and child close behavior, including repeated close.
- Audit schema, array and stream transfer for binds and reads. Cover failed
  imports, partial initialization, early reader close, statement reuse,
  outstanding readers and partition descriptors that outlive native storage.
- Exercise cancellation from another thread during execution. Prevent
  release racing an active call without blocking cancellation behind it.
- Run repeated success and fault cases in isolated JVMs with allocator
  checks and native release counters. Check both leaked and double releases.

**Exit criterion** — Every ownership transition has a regression case.
No outstanding allocations, duplicate callbacks or crashes remain in the
stress runs.

## 4. Establish parity and qualify an experimental release

Use [JNI validation](../jni-validation/) as the reference. Reuse shared
contracts through provider-specific fixtures, keeping JNI out of the FFM
runtime. Track each operation as equivalent, missing in FFM or unsupported
by the underlying driver.

| Area | Evidence required |
| --- | --- |
| Database and connection | Options, manifests, transactions, isolation, catalog and schema selection |
| Statements | SQL, prepare, parameter schemas, batch and stream binds, updates, cancellation |
| Results | Empty and multi-batch reads, nulls, nested types, metadata, partition execution and reads |
| Known gaps | Implement bulk ingestion where JNI supports it and audit inherited default methods |
| Diagnostics | Compare statuses, SQLSTATE, vendor codes and error details on the same failures |

Run SQLite first, then the existing PostgreSQL, Flight SQL, SQL Server and
multi-driver scenarios where supported. Add dedicated Java CI jobs using
a shared manager and real drivers on Linux, macOS and Windows. Exercise
JDK 22 and 25 and document the OS and architecture pairs actually verified.

**Release criterion** — Stage the artifact through the Java release process.
Run a clean external consumer against the staged coordinates without the
ADBC JNI library installed. Publish installation and migration examples
covering native access, Arrow JVM options, manager versions, driver discovery
and known gaps. Keep the release experimental until parity is demonstrated.

## 5. Decide whether to retire JNI

Compare both providers with the same manager version, drivers and workloads.
Record platform build jobs and artifacts, installation steps, binding upkeep
for a representative API change, startup time, small-query latency and
multi-batch throughput. Make no performance claim without measurements.

1. Keep JNI supported during evaluation. If maintaining both costs more
   than the demonstrated benefit, reconsider the experiment before expanding it.
2. Propose deprecation separately after parity, reliable packaging, a tested
   migration guide and maintainer agreement. Reassess Arrow memory and C
   Data readiness and disclose remaining native dependencies.
3. Consider removal only after ADBC drops support for JDK 21 and earlier,
   the agreed deprecation period has elapsed and supported users have a
   migration path. A vendor's JDK 21 support date alone does not trigger it.

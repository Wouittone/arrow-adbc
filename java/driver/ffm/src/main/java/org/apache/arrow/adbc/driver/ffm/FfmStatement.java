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

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.AdbcStatement;
import org.apache.arrow.adbc.core.TypedKey;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.Schema;

final class FfmStatement implements AdbcStatement {
  private final BufferAllocator allocator;
  private final FfmConnection parent;
  private final Arena arena;
  private final MemorySegment handle;
  private final Set<ArrowReader> readers = ConcurrentHashMap.newKeySet();
  private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock(true);
  private VectorSchemaRoot bindRoot;
  private ArrowReader bindReader;
  private volatile boolean closed;

  FfmStatement(BufferAllocator allocator, FfmConnection parent, Arena arena, MemorySegment handle) {
    this.allocator = allocator;
    this.parent = parent;
    this.arena = arena;
    this.handle = handle;
  }

  @Override
  public void cancel() throws AdbcException {
    lifecycleLock.readLock().lock();
    try {
      ensureOpen();
      NativeAdbc.statementCancel(handle);
    } finally {
      lifecycleLock.readLock().unlock();
    }
  }

  @Override
  public synchronized void setSqlQuery(String query) throws AdbcException {
    ensureOpen();
    NativeAdbc.statementSetSqlQuery(handle, query);
  }

  @Override
  public synchronized void setSubstraitPlan(ByteBuffer plan) throws AdbcException {
    ensureOpen();
    ByteBuffer input = plan.duplicate();
    byte[] bytes = new byte[input.remaining()];
    input.get(bytes);
    try (Arena scratch = Arena.ofConfined()) {
      MemorySegment data = scratch.allocate(bytes.length, 1);
      data.copyFrom(MemorySegment.ofArray(bytes));
      NativeAdbc.statementSetSubstraitPlan(handle, data, bytes.length);
    }
  }

  @Override
  public synchronized void bind(VectorSchemaRoot root) throws AdbcException {
    ensureOpen();
    clearBindReader();
    bindRoot = root;
  }

  @Override
  public synchronized void bind(ArrowReader reader) throws AdbcException {
    ensureOpen();
    clearBindReader();
    bindRoot = null;
    bindReader = reader;
  }

  private void clearBindReader() throws AdbcException {
    if (bindReader != null) {
      try {
        bindReader.close();
      } catch (IOException e) {
        throw AdbcException.internal("[ffm] failed to close previous bind reader").withCause(e);
      } finally {
        bindReader = null;
      }
    }
  }

  private void exportBind() throws AdbcException {
    if (bindRoot != null) {
      try (ArrowArray batch = ArrowArray.allocateNew(allocator);
          ArrowSchema schema = ArrowSchema.allocateNew(allocator)) {
        try {
          Data.exportSchema(allocator, bindRoot.getSchema(), null, schema);
          Data.exportVectorSchemaRoot(allocator, bindRoot, null, batch);
          NativeAdbc.statementBind(handle, batch.memoryAddress(), schema.memoryAddress());
        } catch (AdbcException | RuntimeException e) {
          if (batch.snapshot().release != 0) batch.release();
          if (schema.snapshot().release != 0) schema.release();
          throw e;
        }
      }
    } else if (bindReader != null) {
      try (ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator)) {
        Data.exportArrayStream(allocator, bindReader, stream);
        bindReader = null;
        try {
          NativeAdbc.statementBindStream(handle, stream.memoryAddress());
        } catch (AdbcException | RuntimeException e) {
          if (stream.snapshot().release != 0) stream.release();
          throw e;
        }
      }
    }
  }

  @Override
  public synchronized PartitionResult executePartitioned() throws AdbcException {
    ensureOpen();
    exportBind();
    return nextPartition();
  }

  private synchronized PartitionResult nextPartition() throws AdbcException {
    ensureOpen();
    try (ArrowSchema schema = ArrowSchema.allocateNew(allocator)) {
      var result = NativeAdbc.executePartitions(handle, schema.memoryAddress());
      Schema imported =
          schema.snapshot().release == 0 ? null : Data.importSchema(allocator, schema, null);
      return new PartitionResult(imported, result.rows(), result.descriptors());
    }
  }

  @Override
  public double getProgress() throws AdbcException {
    return getOption(new TypedKey<>("adbc.statement.exec.progress", Double.class));
  }

  @Override
  public double getMaxProgress() throws AdbcException {
    return getOption(new TypedKey<>("adbc.statement.exec.max_progress", Double.class));
  }

  @Override
  public synchronized Iterator<PartitionResult> pollPartitioned() throws AdbcException {
    ensureOpen();
    exportBind();
    setOption(new TypedKey<>("adbc.statement.exec.incremental", Boolean.class), true);
    return new Iterator<>() {
      private PartitionResult pending;

      @Override
      public boolean hasNext() {
        if (pending == null) {
          try {
            pending = nextPartition();
          } catch (AdbcException e) {
            throw new IllegalStateException(e);
          }
        }
        return !pending.getPartitionDescriptors().isEmpty();
      }

      @Override
      public PartitionResult next() {
        if (!hasNext()) throw new NoSuchElementException();
        PartitionResult result = pending;
        pending = null;
        return result;
      }
    };
  }

  @Override
  public synchronized QueryResult executeQuery() throws AdbcException {
    ensureOpen();
    exportBind();
    try (ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator)) {
      long rowsAffected = NativeAdbc.statementExecuteQuery(handle, stream.memoryAddress());
      ArrowReader reader =
          new FfmReader(
              allocator, Data.importArrayStream(allocator, stream), readers::remove, () -> {});
      readers.add(reader);
      return new QueryResult(rowsAffected, reader);
    }
  }

  @Override
  public synchronized UpdateResult executeUpdate() throws AdbcException {
    ensureOpen();
    exportBind();
    return new UpdateResult(NativeAdbc.statementExecuteQuery(handle, 0));
  }

  @Override
  public synchronized Schema executeSchema() throws AdbcException {
    ensureOpen();
    exportBind();
    try (ArrowSchema schema = ArrowSchema.allocateNew(allocator)) {
      NativeAdbc.statementExecuteSchema(handle, schema.memoryAddress());
      return Data.importSchema(allocator, schema, null);
    }
  }

  @Override
  public synchronized Schema getParameterSchema() throws AdbcException {
    ensureOpen();
    try (ArrowSchema schema = ArrowSchema.allocateNew(allocator)) {
      NativeAdbc.statementGetParameterSchema(handle, schema.memoryAddress());
      return Data.importSchema(allocator, schema, null);
    }
  }

  @Override
  public synchronized void prepare() throws AdbcException {
    ensureOpen();
    NativeAdbc.statementPrepare(handle);
  }

  @Override
  public synchronized <T> T getOption(TypedKey<T> key) throws AdbcException {
    ensureOpen();
    return FfmOptions.get("Statement", handle, key);
  }

  @Override
  public synchronized <T> void setOption(TypedKey<T> key, T value) throws AdbcException {
    ensureOpen();
    FfmOptions.set("Statement", handle, key, value);
  }

  void ensureOpen() throws AdbcException {
    parent.ensureOpen();
    if (closed) {
      throw AdbcException.invalidState("[ffm] statement is closed");
    }
  }

  @Override
  public synchronized void close() throws AdbcException {
    ArrowReader inputReader;
    ArrayList<ArrowReader> openReaders;
    if (closed) {
      return;
    }
    closed = true;
    inputReader = bindReader;
    bindReader = null;
    bindRoot = null;
    openReaders = new ArrayList<>(readers);
    AdbcException failure = null;
    if (inputReader != null) {
      try {
        inputReader.close();
      } catch (IOException e) {
        failure = AdbcException.internal("[ffm] failed to close bind reader").withCause(e);
      }
    }
    for (ArrowReader reader : openReaders) {
      try {
        reader.close();
      } catch (IOException e) {
        AdbcException closeError =
            AdbcException.internal("[ffm] failed to close query result stream").withCause(e);
        if (failure == null) {
          failure = closeError;
        } else {
          failure.addSuppressed(closeError);
        }
      }
    }
    lifecycleLock.writeLock().lock();
    try {
      NativeAdbc.statementRelease(handle);
    } catch (AdbcException e) {
      if (failure == null) {
        failure = e;
      } else {
        failure.addSuppressed(e);
      }
    } finally {
      lifecycleLock.writeLock().unlock();
      arena.close();
      parent.release(this);
    }
    if (failure != null) {
      throw failure;
    }
  }
}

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
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.Schema;

/** A proxy {@link ArrowReader} that keeps an associated ADBC resource alive. */
final class FfmReader extends ArrowReader {
  private final ArrowReader delegate;
  private final Consumer<ArrowReader> unregister;
  private boolean closed;
  private final Runnable cleanup;

  FfmReader(
      BufferAllocator allocator,
      ArrowReader delegate,
      Consumer<ArrowReader> unregister,
      Runnable cleanup) {
    super(allocator);
    this.delegate = delegate;
    this.unregister = unregister;
    this.cleanup = cleanup;
  }

  @Override
  public synchronized void close(boolean closeReadSource) throws IOException {
    if (closed) return;
    if (!closeReadSource) {
      delegate.close(false);
      return;
    }
    closed = true;
    try {
      delegate.close();
    } finally {
      try {
        cleanup.run();
      } finally {
        unregister.accept(this);
      }
    }
  }

  @Override
  public long bytesRead() {
    return delegate.bytesRead();
  }

  @Override
  public synchronized boolean loadNextBatch() throws IOException {
    if (closed) throw new IOException("ADBC reader is closed");
    return delegate.loadNextBatch();
  }

  @Override
  public Set<Long> getDictionaryIds() {
    return delegate.getDictionaryIds();
  }

  @Override
  public Dictionary lookup(long id) {
    return delegate.lookup(id);
  }

  @Override
  public Map<Long, Dictionary> getDictionaryVectors() throws IOException {
    return delegate.getDictionaryVectors();
  }

  @Override
  public synchronized VectorSchemaRoot getVectorSchemaRoot() throws IOException {
    if (closed) throw new IOException("ADBC reader is closed");
    return delegate.getVectorSchemaRoot();
  }

  @Override
  protected void closeReadSource() {
    // Not actually called because we delegate all public methods
    throw new AssertionError();
  }

  @Override
  protected Schema readSchema() throws IOException {
    // Not actually called because we delegate all public methods
    throw new AssertionError();
  }
}

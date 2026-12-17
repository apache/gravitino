/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.utils;

import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link SharedCloseExecutor}. */
public class TestSharedCloseExecutor {

  @Test
  public void testCloseLaterRunsOffCallingThreadWithoutContextClassLoader() throws Exception {
    CountDownLatch closed = new CountDownLatch(1);
    AtomicReference<Thread> closerThread = new AtomicReference<>();
    AtomicReference<ClassLoader> closerCcl = new AtomicReference<>();

    Closeable resource =
        () -> {
          closerThread.set(Thread.currentThread());
          closerCcl.set(Thread.currentThread().getContextClassLoader());
          closed.countDown();
        };

    SharedCloseExecutor.closeLater(resource);

    Assertions.assertTrue(closed.await(10, TimeUnit.SECONDS));
    Assertions.assertNotSame(Thread.currentThread(), closerThread.get());
    Assertions.assertTrue(closerThread.get().isDaemon());
    Assertions.assertTrue(closerThread.get().getName().startsWith("gravitino-late-result-closer-"));
    Assertions.assertNull(closerCcl.get());
  }

  @Test
  public void testCloseLaterFallsBackToCallingThreadWhenExecutorRejects() {
    AtomicBoolean closed = new AtomicBoolean();
    AtomicReference<Thread> closerThread = new AtomicReference<>();

    SharedCloseExecutor.closeLater(
        task -> {
          throw new RuntimeException("executor rejected");
        },
        (Closeable)
            () -> {
              closerThread.set(Thread.currentThread());
              closed.set(true);
            });

    Assertions.assertTrue(closed.get());
    Assertions.assertSame(Thread.currentThread(), closerThread.get());
  }

  @Test
  public void testCloseLaterSwallowsCloseFailuresAndIgnoresNonCloseables() {
    Assertions.assertDoesNotThrow(() -> SharedCloseExecutor.closeLater(null));
    Assertions.assertDoesNotThrow(() -> SharedCloseExecutor.closeLater("not closeable"));
    Assertions.assertDoesNotThrow(
        () ->
            SharedCloseExecutor.closeLater(
                Runnable::run,
                (Closeable)
                    () -> {
                      throw new IOException("close boom");
                    }));
  }
}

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
import java.security.AccessController;
import java.security.PrivilegedAction;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.security.auth.Subject;
import javax.security.auth.x500.X500Principal;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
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

  @Test
  public void testLateResultsAreClosedByAtMostTheThreadsOfTheCloser() throws Exception {
    ThreadPoolExecutor closer = SharedCloseExecutor.newExecutor();
    int threads = SharedCloseExecutor.maxThreads();
    CountDownLatch blocked = new CountDownLatch(threads);
    CountDownLatch release = new CountDownLatch(1);
    Set<Thread> closers = ConcurrentHashMap.newKeySet();
    try {
      for (int i = 0; i < threads; i++) {
        SharedCloseExecutor.closeLater(
            closer,
            (Closeable)
                () -> {
                  closers.add(Thread.currentThread());
                  blocked.countDown();
                  awaitRelease(release);
                });
      }
      Assertions.assertTrue(blocked.await(10, TimeUnit.SECONDS));

      // With every closer thread busy, the next result is closed on the calling thread.
      AtomicReference<Thread> inline = new AtomicReference<>();
      SharedCloseExecutor.closeLater(closer, (Closeable) () -> inline.set(Thread.currentThread()));
      Assertions.assertSame(Thread.currentThread(), inline.get());
      Assertions.assertEquals(threads, closers.size());
      Assertions.assertEquals(threads, closer.getLargestPoolSize());
    } finally {
      release.countDown();
      closer.shutdown();
    }
  }

  @Test
  @SuppressWarnings("removal") // Subject.doAs and Subject.getSubject, until JDK 24.
  public void testCloserThreadDoesNotKeepTheSubjectOfTheThreadThatCreatesIt() throws Exception {
    // From JDK 23 on, Subject.getSubject throws by default, and from JDK 24 on, a new thread keeps
    // no access control context.
    Assumptions.assumeTrue(Runtime.version().feature() < 23);
    ThreadPoolExecutor closer = SharedCloseExecutor.newExecutor();
    Subject subject =
        new Subject(
            true,
            new HashSet<>(Collections.singleton(new X500Principal("CN=request-user"))),
            Collections.emptySet(),
            Collections.emptySet());
    CountDownLatch closed = new CountDownLatch(1);
    AtomicReference<Subject> seen = new AtomicReference<>();
    AtomicBoolean ranOnRequestThread = new AtomicBoolean();
    Thread request = Thread.currentThread();
    try {
      // The pool has no thread yet, so this creates one on the request thread, as a worker of a
      // catalog creates one under the Subject of its request.
      Subject.doAs(
          subject,
          (PrivilegedAction<Void>)
              () -> {
                SharedCloseExecutor.closeLater(
                    closer,
                    (Closeable)
                        () -> {
                          ranOnRequestThread.set(Thread.currentThread() == request);
                          seen.set(Subject.getSubject(AccessController.getContext()));
                          closed.countDown();
                        });
                return null;
              });
      Assertions.assertTrue(closed.await(10, TimeUnit.SECONDS));
      Assertions.assertFalse(ranOnRequestThread.get());
      Assertions.assertNull(seen.get());
    } finally {
      closer.shutdown();
    }
  }

  // Runs on a closer thread, which would swallow a failed assertion, so it only bounds the wait.
  private static void awaitRelease(CountDownLatch release) {
    try {
      release.await(30, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}

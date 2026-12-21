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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.Closeable;
import java.security.AccessControlContext;
import java.security.AccessController;
import java.security.PrivilegedAction;
import java.security.ProtectionDomain;
import java.util.concurrent.Executor;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared bounded executor for closing late or abandoned {@link Closeable} resources off worker
 * threads that may still receive interrupts.
 *
 * <p>Lives in {@code common} so catalog reloads share a single JVM-wide thread cap instead of
 * accumulating one closer pool per reloaded catalog instance. Worker threads clear their context
 * class loader and do not inherit the access control context of the thread that creates them, so
 * catalog class loaders are not retained or delayed during release.
 */
@SuppressWarnings("removal") // Before JDK 24, a new thread keeps its creator's context.
public final class SharedCloseExecutor {

  private static final Logger LOG = LoggerFactory.getLogger(SharedCloseExecutor.class);

  private static final int MAX_THREADS =
      Math.max(2, Math.min(Runtime.getRuntime().availableProcessors(), 4));

  // A thread created in it holds no protection domain of a catalog class loader, nor the Subject
  // of a request.
  private static final AccessControlContext THREAD_CONTEXT =
      new AccessControlContext(new ProtectionDomain[0]);

  private static final ThreadPoolExecutor EXECUTOR = newExecutor();

  private SharedCloseExecutor() {}

  /**
   * Returns the shared JVM-wide executor for closing late or abandoned resources.
   *
   * @return the shared closer executor
   */
  public static Executor executor() {
    return EXECUTOR;
  }

  /**
   * Closes the given resource if it implements {@link Closeable}, offloading the close to the
   * shared closer executor or running it on the calling thread if all closer threads are busy.
   *
   * @param result the resource to close, ignored if {@code null} or not {@link Closeable}
   */
  public static void closeLater(@Nullable Object result) {
    closeLater(EXECUTOR, result);
  }

  /**
   * Closes the given resource if it implements {@link Closeable} using the provided executor,
   * falling back to the calling thread if handoff fails.
   *
   * @param closer the executor to hand the close task to
   * @param result the resource to close, ignored if {@code null} or not {@link Closeable}
   */
  public static void closeLater(Executor closer, @Nullable Object result) {
    if (!(result instanceof Closeable)) {
      return;
    }
    Runnable close = () -> closeQuietly((Closeable) result);
    try {
      closer.execute(close);
    } catch (Throwable t) {
      LOG.warn("Failed to hand over a result to close", t);
      close.run();
    }
  }

  /**
   * Returns the maximum number of threads in the shared closer pool.
   *
   * @return the pool thread cap
   */
  @VisibleForTesting
  static int maxThreads() {
    return MAX_THREADS;
  }

  private static void closeQuietly(Closeable closeable) {
    try {
      closeable.close();
    } catch (Throwable t) {
      LOG.warn("Failed to close a resource that its caller stopped waiting for", t);
    }
  }

  @VisibleForTesting
  static ThreadPoolExecutor newExecutor() {
    ThreadPoolExecutor closer =
        new ThreadPoolExecutor(
            MAX_THREADS,
            MAX_THREADS,
            5L,
            TimeUnit.SECONDS,
            new SynchronousQueue<>(),
            new ThreadFactoryBuilder()
                .setDaemon(true)
                .setNameFormat("gravitino-late-result-closer-%d")
                .setThreadFactory(
                    task ->
                        AccessController.doPrivileged(
                            (PrivilegedAction<Thread>)
                                () -> {
                                  Thread thread = new Thread(task);
                                  // Clear the context class loader so releasing a catalog class
                                  // loader neither retains it nor waits on shared closer threads.
                                  thread.setContextClassLoader(null);
                                  return thread;
                                },
                            THREAD_CONTEXT))
                .build(),
            (task, executor) -> task.run());
    closer.allowCoreThreadTimeOut(true);
    return closer;
  }
}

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
package org.apache.gravitino.server;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lets a JVM shutdown hook wait for the main thread to finish stopping a server.
 *
 * <p>When the process gets SIGTERM, the web server's own shutdown thread stops it, the main thread
 * returns from {@code join()} and stops the rest of the server. The JVM exits as soon as every
 * shutdown hook returns, even if the main thread is still stopping, so a hook calls {@link
 * #awaitStopped(long)} to keep the JVM alive until {@link #markStopped()} is called or the timeout
 * passes.
 */
public class ServerShutdownWaiter {

  private static final Logger LOG = LoggerFactory.getLogger(ServerShutdownWaiter.class);

  private final CountDownLatch stopped = new CountDownLatch(1);

  /** Marks the server as stopped, so a waiting shutdown hook returns. */
  public void markStopped() {
    stopped.countDown();
  }

  /**
   * Waits until the server is stopped or the timeout passes.
   *
   * @param timeoutMs the longest time to wait, in milliseconds
   * @return true if the server stopped within the timeout
   */
  public boolean awaitStopped(long timeoutMs) {
    try {
      boolean done = stopped.await(timeoutMs, TimeUnit.MILLISECONDS);
      if (!done) {
        LOG.warn("The server did not stop within {} ms", timeoutMs);
      }
      return done;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.warn("Interrupted while waiting for the server to stop", e);
      return false;
    }
  }
}

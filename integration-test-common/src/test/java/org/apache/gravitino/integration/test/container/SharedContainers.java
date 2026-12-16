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
package org.apache.gravitino.integration.test.container;

import java.util.Map;
import org.testcontainers.containers.Network;

/**
 * Decides whether a container is kept running for the next Gradle test task. Each test task runs in
 * its own JVM, so without this every module starts its own copy of the same container. Sharing is
 * opt-in through environment variables that only CI sets.
 *
 * <p>A shared container uses Testcontainers reuse, which finds a running container created with the
 * same settings. The scope is one of those settings, so containers are only shared inside one CI
 * job, even when several jobs use the same Docker daemon.
 */
final class SharedContainers {

  /** Set to {@code true} to keep shared containers running between test tasks. */
  static final String ENABLED_ENV = "GRAVITINO_IT_SHARED_CONTAINERS";

  /** Identifies the CI job; containers are only shared between test tasks with the same scope. */
  static final String SCOPE_ENV = "GRAVITINO_IT_SHARED_SCOPE";

  /** Testcontainers only reuses containers when this is {@code true}. */
  static final String TESTCONTAINERS_REUSE_ENV = "TESTCONTAINERS_REUSE_ENABLE";

  /** Label that marks a shared container, so CI can remove them at the end of the job. */
  static final String SLOT_LABEL = "org.apache.gravitino.it.shared-slot";

  /** Label with the scope of a shared container, so CI only removes the containers of its job. */
  static final String SCOPE_LABEL = "org.apache.gravitino.it.shared-scope";

  static final String KERBEROS_HIVE_SLOT = "kerberos-hive";

  static final String HIVE_SLOT = "hive";

  /** Set to {@code true} to start Hive containers without HiveServer2, which no test uses. */
  static final String SKIP_HIVESERVER2_ENV = "GRAVITINO_IT_SKIP_HIVESERVER2";

  private SharedContainers() {}

  /**
   * Returns whether containers may be shared between test tasks.
   *
   * @param env the environment of the test JVM
   * @param network the network the containers use, or null for the default bridge network
   * @return true if sharing is enabled
   */
  static boolean enabled(Map<String, String> env, Network network) {
    // Every JVM removes and recreates the custom network, which fails while a kept container is
    // still attached to it.
    return network == null
        && "true".equalsIgnoreCase(env.get(ENABLED_ENV))
        && "true".equalsIgnoreCase(env.get(TESTCONTAINERS_REUSE_ENV));
  }

  /**
   * Returns whether Hive containers are started without HiveServer2.
   *
   * @param env the environment of the test JVM
   * @return true if HiveServer2 is skipped
   */
  static boolean skipHiveServer2(Map<String, String> env) {
    return "true".equalsIgnoreCase(env.get(SKIP_HIVESERVER2_ENV));
  }

  /**
   * Returns the scope that shared containers are created with.
   *
   * @param env the environment of the test JVM
   * @return the scope, or {@code local} if none is set; containers shared in the {@code local}
   *     scope keep running until they are removed, for example with {@code docker rm -f $(docker ps
   *     -q --filter label=org.apache.gravitino.it.shared-scope=local)}
   */
  static String scope(Map<String, String> env) {
    String scope = env.get(SCOPE_ENV);
    return scope == null || scope.isEmpty() ? "local" : scope;
  }
}

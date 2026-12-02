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
package org.apache.gravitino.authorization;

import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/**
 * Thread-scoped bridge that lets REST authorization layers enforce table-location scope on the
 * final provisioned location right before a catalog writes metadata or touches storage.
 */
public final class TableLocationAuthorizationContext {

  private static final ThreadLocal<Consumer<String>> AUTHORIZER = new ThreadLocal<>();

  private TableLocationAuthorizationContext() {}

  /**
   * Runs {@code action} with {@code authorizer} installed for provisioned table-location checks.
   *
   * @param authorizer callback invoked with the final provisioned location before table creation.
   * @param action the table creation action to execute.
   * @param <T> the return type of {@code action}.
   * @return the result of {@code action}.
   */
  public static <T> T runWithAuthorizer(Consumer<String> authorizer, Supplier<T> action) {
    Consumer<String> previous = AUTHORIZER.get();
    AUTHORIZER.set(authorizer);
    try {
      return action.get();
    } finally {
      if (previous == null) {
        AUTHORIZER.remove();
      } else {
        AUTHORIZER.set(previous);
      }
    }
  }

  /**
   * Validates the final provisioned table location against any active authorizer on this thread.
   *
   * @param provisionedLocation the location produced by the catalog's location provider.
   */
  public static void checkProvisionedLocation(@Nullable String provisionedLocation) {
    Consumer<String> authorizer = AUTHORIZER.get();
    if (authorizer != null) {
      authorizer.accept(provisionedLocation);
    }
  }
}

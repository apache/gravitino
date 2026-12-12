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

import java.util.function.BiConsumer;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/**
 * Thread-scoped bridge that lets REST authorization layers enforce table-location scope on the
 * requested and provisioned locations around the catalog's location provider.
 */
public final class TableLocationAuthorizationContext {

  private static final ThreadLocal<BiConsumer<String, String>> AUTHORIZER = new ThreadLocal<>();

  private TableLocationAuthorizationContext() {}

  /**
   * Runs {@code action} with {@code authorizer} installed for requested and provisioned location
   * checks.
   *
   * @param authorizer callback receiving the catalog root and table location, or null to run the
   *     action directly.
   * @param action the table creation action to execute.
   * @param <T> the return type of {@code action}.
   * @return the result of {@code action}.
   */
  public static <T> T runWithAuthorizer(
      @Nullable BiConsumer<String, String> authorizer, Supplier<T> action) {
    if (authorizer == null) {
      return action.get();
    }
    BiConsumer<String, String> previous = AUTHORIZER.get();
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
   * Checks a requested or provisioned table location with the active authorizer.
   *
   * @param catalogLocation the catalog location supplied to the provider, or null if unset.
   * @param tableLocation the requested or provisioned location, or null when the request omits it.
   */
  public static void checkLocation(
      @Nullable String catalogLocation, @Nullable String tableLocation) {
    BiConsumer<String, String> authorizer = AUTHORIZER.get();
    if (authorizer != null) {
      authorizer.accept(catalogLocation, tableLocation);
    }
  }
}

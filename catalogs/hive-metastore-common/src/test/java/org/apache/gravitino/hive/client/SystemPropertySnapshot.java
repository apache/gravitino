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
package org.apache.gravitino.hive.client;

import java.util.HashMap;
import java.util.Map;

/**
 * The values some JVM-wide system properties had when it was captured, to put them back after a
 * test class changed them. A property that was not set is cleared again.
 */
final class SystemPropertySnapshot {

  private final Map<String, String> values;

  private SystemPropertySnapshot(Map<String, String> values) {
    this.values = values;
  }

  /**
   * Captures the current values of the given properties.
   *
   * @param keys the property names
   * @return the snapshot
   */
  static SystemPropertySnapshot capture(String... keys) {
    Map<String, String> values = new HashMap<>();
    for (String key : keys) {
      values.put(key, System.getProperty(key));
    }
    return new SystemPropertySnapshot(values);
  }

  /** Sets every captured property back to its captured value, or clears it if it was not set. */
  void restore() {
    values.forEach(
        (key, value) -> {
          if (value == null) {
            System.clearProperty(key);
          } else {
            System.setProperty(key, value);
          }
        });
  }
}

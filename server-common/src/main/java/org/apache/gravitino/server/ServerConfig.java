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

import java.io.File;
import java.util.Optional;
import java.util.Properties;
import org.apache.gravitino.Config;
import org.apache.gravitino.config.ConfigBuilder;
import org.apache.gravitino.config.ConfigConstants;
import org.apache.gravitino.config.ConfigEntry;

public class ServerConfig extends Config {

  public static final ConfigEntry<Integer> SERVER_SHUTDOWN_TIMEOUT =
      new ConfigBuilder("gravitino.server.shutdown.timeout")
          .doc("The stop idle timeout(millis) of the Gravitino Server")
          .version("0.1.0")
          .intConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(3 * 1000);

  public static final ConfigEntry<Long> HEALTH_ENTITY_STORE_PROBE_TIMEOUT_MS =
      new ConfigBuilder("gravitino.server.health.entityStore.probeTimeoutMs")
          .doc(
              "Timeout in milliseconds for the entity-store readiness probe used by /api/health/ready")
          .version(ConfigConstants.VERSION_1_3_0)
          .longConf()
          .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
          .createWithDefault(2000L);

  /** The key, relative to a service prefix, of a standalone service's shutdown timeout. */
  public static final String SHUTDOWN_TIMEOUT_KEY = "shutdown.timeout";

  public ServerConfig(boolean loadDefaults) {
    super(loadDefaults);
  }

  public ServerConfig() {
    this(true);
  }

  /**
   * Returns the shutdown timeout of a standalone service, such as the Iceberg or Lance REST server.
   * The service reads {@code <servicePrefix>shutdown.timeout}, for example {@code
   * gravitino.iceberg-rest.shutdown.timeout}, and reads {@link #SERVER_SHUTDOWN_TIMEOUT} only when
   * that key is not set. Call it at startup, so that an invalid value fails there.
   *
   * @param config the configuration of the service
   * @param servicePrefix the prefix of the service's keys, for example {@code
   *     gravitino.iceberg-rest.}
   * @return the shutdown timeout in milliseconds
   * @throws IllegalArgumentException if the effective value is not positive
   */
  public static int getServiceShutdownTimeout(Config config, String servicePrefix) {
    ConfigEntry<Optional<Integer>> entry =
        new ConfigBuilder(servicePrefix + SHUTDOWN_TIMEOUT_KEY)
            .doc("The stop idle timeout(millis) of a standalone Gravitino service")
            .version("0.1.0")
            .intConf()
            .checkValue(value -> value > 0, ConfigConstants.POSITIVE_NUMBER_ERROR_MSG)
            .createWithOptional();
    Optional<Integer> serviceTimeout = config.get(entry);
    return serviceTimeout.isPresent() ? serviceTimeout.get() : config.get(SERVER_SHUTDOWN_TIMEOUT);
  }

  public static ServerConfig loadConfig(String confPath, String defaultConfigName) {
    ServerConfig serverConfig = new ServerConfig();
    try {
      if (confPath.isEmpty()) {
        // Load default conf
        serverConfig.loadFromFile(defaultConfigName);
      } else {
        Properties properties = serverConfig.loadPropertiesFromFile(new File(confPath));
        serverConfig.loadFromProperties(properties);
      }
    } catch (Exception exception) {
      throw new IllegalArgumentException("Failed to load conf from file " + confPath, exception);
    }
    return serverConfig;
  }
}

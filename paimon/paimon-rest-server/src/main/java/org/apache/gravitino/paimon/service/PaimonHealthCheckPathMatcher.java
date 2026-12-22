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
package org.apache.gravitino.paimon.service;

import java.util.Set;
import org.apache.gravitino.server.web.HealthCheckPathMatcher;

/**
 * A {@link HealthCheckPathMatcher} for the Paimon REST server that additionally recognises {@code
 * /paimon/health}, {@code /paimon/health/live}, and {@code /paimon/health/ready} as health check
 * endpoints, so that audit and authentication filters treat them as probe traffic.
 */
public class PaimonHealthCheckPathMatcher extends HealthCheckPathMatcher {

  private static final Set<String> HEALTH_PATHS =
      Set.of("/paimon/health", "/paimon/health/live", "/paimon/health/ready");

  @Override
  public boolean isHealthCheckPath(String path) {
    if (super.isHealthCheckPath(path)) {
      return true;
    }
    return path != null && HEALTH_PATHS.contains(path);
  }
}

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
package org.apache.gravitino.secret;

import java.util.Map;

/**
 * Interface to retrieve plaintext secret properties for a metadata object.
 *
 * <p>With authorization enabled, callers with metadata access but without {@code USE_SECRETS}
 * receive an empty map. Static credential keys and sensitive-named {@code lance.storage.*} options
 * also require {@code INCLUDE_CREDENTIAL_SECRETS}. Metalake owners pass both checks.
 *
 * <p>Subject to these checks, returns:
 *
 * <ul>
 *   <li>Authorized secret-URN properties, resolved via the secret manager (including keys that may
 *       also be delivered via {@link org.apache.gravitino.credential.SupportsCredentials}). Table
 *       properties support only inline recovery.
 *   <li>Stored plaintext for every property declared {@code hidden} but not {@code reserved} in
 *       entity metadata (no sensitive-name keyword gate), so shortening the server sensitive-key
 *       keyword list cannot leave a masked property without a recovery path. Reserved+hidden
 *       internal keys such as {@code gravitino.identifier} are never returned.
 *   <li>Stored plaintext for sensitive-named undeclared keys and non-reserved keys declared only by
 *       the Lance storage prefix. The default keywords are {@code secret}, {@code password}, {@code
 *       token}, {@code credential}, {@code access}, or {@code account}, case-insensitive. The
 *       server can configure these keywords. Matching properties remain usable after API responses
 *       mask them as {@code ******}.
 * </ul>
 *
 * <p>Other declared non-hidden configuration keys are not returned as inline secrets (for example
 * {@code credential-providers}). Normal non-sensitive properties are not included; combine with
 * {@code load*().properties()} on the client.
 */
public interface SupportsSecrets {

  /**
   * Returns plaintext secret properties for this metadata object.
   *
   * <p>See the interface javadoc for which keys are recovered.
   *
   * @return a map of property key to plaintext value; never null, may be empty
   */
  Map<String, String> getSecrets();
}

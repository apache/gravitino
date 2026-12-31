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
package org.apache.gravitino.connector.authorization;

import java.util.Map;
import java.util.Set;
import org.apache.gravitino.authorization.MetadataObjectChange;

/**
 * Interface for authorization User and Group plugin operation of the underlying access control
 * system.
 */
interface MetadataAuthorizationPlugin {
  /**
   * @return whether a Hive catalog drop requires a verified warehouse location
   */
  default boolean requiresCatalogLocation() {
    return false;
  }

  /**
   * Identifies shared policy services without initializing another catalog's authorization plugins.
   *
   * @param identity provider, chain names and service identifiers of another catalog
   * @return opaque identifiers of services shared with this plugin
   */
  default Set<String> sharedCatalogLocationServices(Map<String, String> identity) {
    return Set.of();
  }

  /**
   * Removes a Hive catalog after all required warehouse locations have been resolved.
   *
   * @param removal catalog removal with the warehouse location
   * @param peerLocations other warehouses by policy service across all metalakes
   * @param validateLocations synchronous check to run after policy lookup and before modifying
   *     warehouse policies. If it throws, abort the operation and propagate the failure.
   * @return true on success, including when a shared resource must be retained
   */
  default Boolean onCatalogRemoval(
      MetadataObjectChange.RemoveMetadataObject removal,
      Map<String, Set<String>> peerLocations,
      Runnable validateLocations) {
    return onMetadataUpdated(removal);
  }

  /**
   * Removes only warehouse policies published for a different Hive catalog in this metalake. A
   * composite plugin must skip members that do not publish warehouse grants.
   *
   * @param removal the Hive catalog and its warehouse, not the publishing catalog
   * @param peerLocations remaining warehouses by policy service
   * @param validateLocations check to run before modifying warehouse policies
   * @return true on success or when this plugin does not manage warehouse policies
   */
  default Boolean onWarehouseRemoval(
      MetadataObjectChange.RemoveMetadataObject removal,
      Map<String, Set<String>> peerLocations,
      Runnable validateLocations) {
    return requiresCatalogLocation()
        ? onCatalogRemoval(removal, peerLocations, validateLocations)
        : Boolean.TRUE;
  }

  /**
   * Updates permissions in the underlying system. Catalog removal runs after drop validation and
   * before Gravitino deletes the catalog. Return true if cleanup succeeded or the privileges are
   * already absent. A false or null result or an exception aborts the drop. A later plugin or the
   * local delete may still fail, so a retry can repeat the same removal.
   *
   * @param changes metadata object changes apply to the role.
   * @return True if the update operation is successful; False if the update operation fails.
   * @throws RuntimeException If update role encounters storage issues.
   */
  Boolean onMetadataUpdated(MetadataObjectChange... changes) throws RuntimeException;
}

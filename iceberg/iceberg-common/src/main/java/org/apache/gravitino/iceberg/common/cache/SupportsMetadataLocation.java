/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.gravitino.iceberg.common.cache;

import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.iceberg.catalog.TableIdentifier;

/** An interface that supports retrieving the metadata location for a table. */
public interface SupportsMetadataLocation {
  /** The property key used to store or reference the metadata location of a table. */
  String METADATA_LOCATION_PROP = "metadata_location";

  /**
   * Retrieves the metadata location for the specified table.
   *
   * @param tableIdentifier the identifier of the table to retrieve metadata location for
   * @return the metadata location of the table as a String
   */
  String metadataLocation(TableIdentifier tableIdentifier);

  /**
   * Looks up current metadata pointers whose standard-layout table roots may overlap a location.
   *
   * @param location requested table location
   * @return candidate pointers, or empty when bulk lookup is not supported
   */
  default Optional<Map<TableIdentifier, String>> metadataLocationCandidates(String location) {
    return Optional.empty();
  }

  /**
   * Looks up overlapping standard-layout pointers and an exact registration source pointer.
   *
   * @param location requested table location
   * @param metadataLocation requested metadata pointer, or null outside registration
   * @return candidate pointers, or empty when bulk lookup is not supported
   */
  default Optional<Map<TableIdentifier, String>> metadataLocationCandidates(
      String location, @Nullable String metadataLocation) {
    return metadataLocationCandidates(location);
  }

  /**
   * Returns current metadata pointers for all tables in the catalog without reading table metadata
   * files, enabling a single discovery pass across multiple requested paths and custom storage
   * roots.
   *
   * @return all live table metadata pointers, or empty when bulk enumeration is not supported
   */
  default Optional<Map<TableIdentifier, String>> allTableMetadataLocations() {
    return Optional.empty();
  }
}

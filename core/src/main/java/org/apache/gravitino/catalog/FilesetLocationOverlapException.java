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
package org.apache.gravitino.catalog;

import com.google.common.collect.ImmutableList;
import java.util.Collection;
import java.util.List;
import org.apache.gravitino.NameIdentifier;

/**
 * Thrown when a fileset may not use a storage location because it overlaps the location of another
 * fileset, and dropping one of the two would delete data of the other.
 *
 * <p>The message never names the other filesets, because the caller may not be allowed to see them.
 * Whoever reports the failure decides which of {@link #overlappingFilesets()} to name.
 */
public class FilesetLocationOverlapException extends IllegalArgumentException {

  /** How to resolve a rejected request. */
  public static final String RESOLUTION =
      "Use another storage location, or make both filesets EXTERNAL";

  // Not serialized: the names are only for the server that decides which of them to show.
  private final transient List<NameIdentifier> overlappingFilesets;

  /**
   * Creates the exception.
   *
   * @param overlappingFilesets the filesets whose locations overlap the requested ones
   */
  public FilesetLocationOverlapException(Collection<NameIdentifier> overlappingFilesets) {
    super(
        String.format(
            "The storage location overlaps the storage locations of %d other fileset(s). %s",
            overlappingFilesets.size(), RESOLUTION));
    this.overlappingFilesets = ImmutableList.copyOf(overlappingFilesets);
  }

  /**
   * Returns the filesets whose locations overlap the requested ones.
   *
   * @return the identifiers of the filesets, empty if the exception was deserialized
   */
  public List<NameIdentifier> overlappingFilesets() {
    return overlappingFilesets == null ? ImmutableList.of() : overlappingFilesets;
  }
}

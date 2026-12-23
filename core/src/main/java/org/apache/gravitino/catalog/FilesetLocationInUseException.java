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
import org.apache.gravitino.exceptions.InUseException;

/**
 * Thrown when a drop would delete data under the storage location of another fileset.
 *
 * <p>The message never names the other filesets, because the caller may not be allowed to see them.
 * Whoever reports the failure decides which of {@link #conflictingFilesets()} to name.
 */
public class FilesetLocationInUseException extends InUseException {

  /** How to resolve a refused drop. */
  public static final String RESOLUTION =
      "To resolve it, drop the overlapping EXTERNAL filesets first, or, for two overlapping "
          + "MANAGED filesets, convert one of them to EXTERNAL and drop it, depending on which data "
          + "should survive. If an overlapping EXTERNAL fileset must stay, convert the MANAGED "
          + "fileset to EXTERNAL, drop it, and remove the remaining files by hand";

  // Not serialized: the names are only for the server that decides which of them to show.
  private final transient List<NameIdentifier> conflictingFilesets;

  /**
   * Creates the exception.
   *
   * @param conflictingFilesets the filesets whose locations overlap the ones to be deleted
   */
  public FilesetLocationInUseException(Collection<NameIdentifier> conflictingFilesets) {
    super(
        "Cannot drop: the drop would delete the data of %d other fileset(s) with overlapping "
            + "storage locations. %s",
        conflictingFilesets.size(), RESOLUTION);
    this.conflictingFilesets = ImmutableList.copyOf(conflictingFilesets);
  }

  /**
   * Returns the filesets whose locations overlap the ones to be deleted.
   *
   * @return the identifiers of the filesets, empty if the exception was deserialized
   */
  public List<NameIdentifier> conflictingFilesets() {
    return conflictingFilesets == null ? ImmutableList.of() : conflictingFilesets;
  }
}

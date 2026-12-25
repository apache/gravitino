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
package org.apache.gravitino.meta;

import javax.annotation.Nullable;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.file.Fileset;

/** One storage location of the current version of a fileset. */
public class FilesetLocation {

  private final long rowId;

  private final long filesetId;

  private final NameIdentifier filesetIdent;

  private final Fileset.Type filesetType;

  @Nullable private final String location;

  /**
   * Creates a fileset location.
   *
   * @param rowId the ID of the stored location row, used to page through locations
   * @param filesetId the fileset ID
   * @param filesetIdent the fileset identifier
   * @param filesetType the fileset type
   * @param location the stored storage location
   */
  public FilesetLocation(
      long rowId,
      long filesetId,
      NameIdentifier filesetIdent,
      Fileset.Type filesetType,
      @Nullable String location) {
    this.rowId = rowId;
    this.filesetId = filesetId;
    this.filesetIdent = filesetIdent;
    this.filesetType = filesetType;
    this.location = location;
  }

  /**
   * Returns the ID of the stored location row.
   *
   * @return the row ID
   */
  public long rowId() {
    return rowId;
  }

  /**
   * Returns the fileset ID.
   *
   * @return the fileset ID
   */
  public long filesetId() {
    return filesetId;
  }

  /**
   * Returns the fileset identifier.
   *
   * @return the identifier
   */
  public NameIdentifier filesetIdent() {
    return filesetIdent;
  }

  /**
   * Returns the fileset type.
   *
   * @return the type
   */
  public Fileset.Type filesetType() {
    return filesetType;
  }

  /**
   * Returns the storage location.
   *
   * @return the location as stored
   */
  @Nullable
  public String location() {
    return location;
  }
}

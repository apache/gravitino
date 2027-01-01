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
package org.apache.gravitino.storage.relational.po;

/**
 * A storage location row of the current version of a fileset, with the names that identify the
 * fileset. MyBatis fills the fields by name.
 */
public class FilesetLocationPO {
  private Long rowId;
  private Long filesetId;
  private String catalogName;
  private String schemaName;
  private String filesetName;
  private String type;
  private String storageLocation;

  /**
   * Returns the ID of the location row.
   *
   * @return the row ID
   */
  public Long getRowId() {
    return rowId;
  }

  /**
   * Returns the fileset ID.
   *
   * @return the fileset ID
   */
  public Long getFilesetId() {
    return filesetId;
  }

  /**
   * Returns the catalog name.
   *
   * @return the catalog name
   */
  public String getCatalogName() {
    return catalogName;
  }

  /**
   * Returns the schema name.
   *
   * @return the schema name
   */
  public String getSchemaName() {
    return schemaName;
  }

  /**
   * Returns the fileset name.
   *
   * @return the fileset name
   */
  public String getFilesetName() {
    return filesetName;
  }

  /**
   * Returns the fileset type.
   *
   * @return the type name
   */
  public String getType() {
    return type;
  }

  /**
   * Returns the storage location.
   *
   * @return the location as stored
   */
  public String getStorageLocation() {
    return storageLocation;
  }
}

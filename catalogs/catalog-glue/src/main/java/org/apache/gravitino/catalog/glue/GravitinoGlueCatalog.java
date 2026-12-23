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
package org.apache.gravitino.catalog.glue;

import com.google.common.base.Preconditions;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.aws.glue.GlueCatalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;

/**
 * A {@link GlueCatalog} that can open a table from a metadata location already read from Glue.
 *
 * <p>This can be removed once the Iceberg dependency stops retrying permission errors during
 * metadata refresh, see https://github.com/apache/iceberg/pull/17400.
 */
class GravitinoGlueCatalog extends GlueCatalog {

  /**
   * Opens a read-only table at the given metadata location. Unlike {@link #loadTable}, this neither
   * queries Glue nor goes through the metadata refresh, which retries most read failures for about
   * 90 seconds. The metadata file is read on the first access to the returned table.
   *
   * @param identifier the table identifier
   * @param metadataLocation the metadata file location recorded in Glue
   * @return a read-only table that cannot commit changes
   * @throws NoSuchTableException if {@code metadataLocation} is null
   */
  Table loadStaticTable(TableIdentifier identifier, String metadataLocation) {
    if (metadataLocation == null) {
      throw new NoSuchTableException("Table %s has no metadata location", identifier);
    }

    return new BaseTable(
        new CatalogStaticTableOperations(metadataLocation, newTableOps(identifier)),
        identifier.toString());
  }

  /**
   * Prepares the registration of a table from an existing metadata file, as {@link
   * #registerTable(TableIdentifier, String)} does, but without reading the file yet. Creating the
   * file's {@link FileIO} and client happens here, so their configuration errors are reported apart
   * from errors in the file.
   *
   * @param identifier the table identifier
   * @param metadataLocation the location of the metadata file to register
   * @return the registration, whose metadata is read by {@link Registration#readMetadata()}
   */
  Registration openRegistration(TableIdentifier identifier, String metadataLocation) {
    Preconditions.checkArgument(
        identifier != null && isValidIdentifier(identifier), "Invalid identifier: %s", identifier);
    TableOperations ops = newTableOps(identifier);
    return new Registration(identifier, ops, ops.io().newInputFile(metadataLocation));
  }

  /**
   * Creates the Glue entry of a registration with the metadata the caller read and checked, so the
   * entry points at exactly that metadata and the file is not read again.
   *
   * @param registration the registration from {@link #openRegistration}
   * @param metadata the metadata returned by {@link Registration#readMetadata()}
   * @throws AlreadyExistsException if an Iceberg table with the identifier exists
   */
  void register(Registration registration, TableMetadata metadata) {
    if (tableExists(registration.identifier)) {
      throw new AlreadyExistsException("Table already exists: %s", registration.identifier);
    }
    // A new table whose metadata already has a file location is committed without writing a file.
    registration.ops.commit(null, metadata);
  }

  /**
   * A table being registered. It holds on to the catalog's operations, because the catalog closes
   * their {@link FileIO} once the operations are garbage collected.
   */
  static class Registration {
    private final TableIdentifier identifier;
    private final TableOperations ops;
    private final InputFile metadataFile;

    private Registration(TableIdentifier identifier, TableOperations ops, InputFile metadataFile) {
      this.identifier = identifier;
      this.ops = ops;
      this.metadataFile = metadataFile;
    }

    /**
     * Reads and parses the metadata file.
     *
     * @return the parsed metadata
     * @throws IllegalArgumentException if the location does not contain {@code .metadata.json}, or
     *     the file is JSON but not Iceberg table metadata
     * @throws ValidationException if the metadata fails Iceberg's own checks, such as a schema with
     *     two fields of the same name
     * @throws RuntimeIOException if reading the file fails with an I/O error or the file is not
     *     JSON; a missing or denied file surfaces as the FileIO's own exception
     */
    TableMetadata readMetadata() {
      return TableMetadataParser.read(metadataFile);
    }
  }

  /**
   * Static operations that hold on to the catalog's operations, because the catalog closes a {@link
   * FileIO} once the operations it was created for are garbage collected.
   */
  private static class CatalogStaticTableOperations extends StaticTableOperations {
    private final TableOperations catalogOperations;

    CatalogStaticTableOperations(String metadataLocation, TableOperations catalogOperations) {
      super(metadataLocation, catalogOperations.io());
      this.catalogOperations = catalogOperations;
    }

    @Override
    public FileIO io() {
      return catalogOperations.io();
    }
  }
}

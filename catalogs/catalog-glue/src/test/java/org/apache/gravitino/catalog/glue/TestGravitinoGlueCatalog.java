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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.model.S3Exception;

class TestGravitinoGlueCatalog {

  private static final TableIdentifier IDENTIFIER = TableIdentifier.of("db", "t");
  private static final String METADATA_LOCATION = "s3://bucket/db/t/metadata/00001.metadata.json";

  @Test
  void testLoadStaticTableReadsMetadataFile() {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            schema, PartitionSpec.unpartitioned(), "s3://bucket/db/t", Map.of("k", "v"));
    InMemoryFileIO io = new InMemoryFileIO();
    io.addFile(
        METADATA_LOCATION, TableMetadataParser.toJson(metadata).getBytes(StandardCharsets.UTF_8));

    Table table =
        catalogWith(mock(TableOperations.class), io).loadStaticTable(IDENTIFIER, METADATA_LOCATION);

    assertEquals("id", table.schema().columns().get(0).name());
    assertEquals("v", table.properties().get("k"));
    assertEquals(IDENTIFIER.toString(), table.name());
  }

  @Test
  void testLoadStaticTableDoesNotRetryDeniedRead() {
    FileIO io = mock(FileIO.class);
    when(io.newInputFile(METADATA_LOCATION))
        .thenThrow(S3Exception.builder().statusCode(403).build());
    TableOperations ops = mock(TableOperations.class);

    Table table = catalogWith(ops, io).loadStaticTable(IDENTIFIER, METADATA_LOCATION);

    assertThrows(S3Exception.class, table::properties);
    verify(io, times(1)).newInputFile(METADATA_LOCATION);
    verify(ops, never()).current();
    verify(ops, never()).refresh();
  }

  @Test
  void testLoadStaticTableRequiresMetadataLocation() {
    GravitinoGlueCatalog catalog = catalogWith(mock(TableOperations.class), mock(FileIO.class));

    assertThrows(NoSuchTableException.class, () -> catalog.loadStaticTable(IDENTIFIER, null));
  }

  @Test
  void testLoadStaticTableKeepsSourceOperationsReachable() {
    AtomicReference<WeakReference<TableOperations>> source = new AtomicReference<>();
    GravitinoGlueCatalog catalog =
        new GravitinoGlueCatalog() {
          @Override
          protected TableOperations newTableOps(TableIdentifier identifier) {
            TableOperations ops = new StaticTableOperations(METADATA_LOCATION, mock(FileIO.class));
            source.set(new WeakReference<>(ops));
            return ops;
          }
        };

    Table table = catalog.loadStaticTable(IDENTIFIER, METADATA_LOCATION);
    for (int i = 0; i < 10 && source.get().get() != null; i++) {
      System.gc();
    }

    // The catalog closes the FileIO of operations that were garbage collected.
    assertNotNull(source.get().get());
    assertEquals(IDENTIFIER.toString(), table.name());
  }

  @Test
  void testRegistrationCommitsTheMetadataItRead() {
    TableMetadata metadata = metadataWithProperty("k", "v");
    InMemoryFileIO files = new InMemoryFileIO();
    files.addFile(
        METADATA_LOCATION, TableMetadataParser.toJson(metadata).getBytes(StandardCharsets.UTF_8));
    FileIO io = spy(files);
    TableOperations ops = mock(TableOperations.class);
    GravitinoGlueCatalog catalog = registrationCatalog(ops, io, false);

    GravitinoGlueCatalog.Registration registration =
        catalog.openRegistration(IDENTIFIER, METADATA_LOCATION);
    // The input file, and with it the S3 client, is created when the registration is opened.
    verify(io).newInputFile(METADATA_LOCATION);
    TableMetadata read = registration.readMetadata();
    catalog.register(registration, read);

    assertEquals("v", read.properties().get("k"));
    // The entry is created from the metadata the caller checked, and the file is read only once.
    verify(ops).commit(null, read);
    verify(io, times(1)).newInputFile(METADATA_LOCATION);
  }

  @Test
  void testOpeningARegistrationReportsAnErrorBuildingTheFileClient() {
    // S3FileIO builds the S3 client for the file in newInputFile; a bad endpoint fails there.
    FileIO io = mock(FileIO.class);
    IllegalArgumentException badEndpoint =
        new IllegalArgumentException("Illegal character in authority: http://bad host");
    when(io.newInputFile(METADATA_LOCATION)).thenThrow(badEndpoint);
    GravitinoGlueCatalog catalog = registrationCatalog(mock(TableOperations.class), io, false);

    // Raised by openRegistration, not by readMetadata, so the caller keeps it apart from errors in
    // the file.
    assertSame(
        badEndpoint,
        assertThrows(
            IllegalArgumentException.class,
            () -> catalog.openRegistration(IDENTIFIER, METADATA_LOCATION)));
  }

  @Test
  void testRegistrationRefusesAnExistingTableWithoutCommitting() {
    TableOperations ops = mock(TableOperations.class);
    // The file is not read here, so the test needs no file of its own. InMemoryFileIO shares its
    // files across the JVM, and relying on one written by another test would depend on order.
    FileIO io = mock(FileIO.class);
    when(io.newInputFile(METADATA_LOCATION)).thenReturn(mock(InputFile.class));
    GravitinoGlueCatalog catalog = registrationCatalog(ops, io, true);
    GravitinoGlueCatalog.Registration registration =
        catalog.openRegistration(IDENTIFIER, METADATA_LOCATION);

    assertThrows(
        AlreadyExistsException.class,
        () -> catalog.register(registration, metadataWithProperty("k", "v")));
    verify(ops, never()).commit(any(), any());
  }

  @Test
  void testRegistrationReportsParserFailuresAsTheSdkDoes() {
    InMemoryFileIO io = new InMemoryFileIO();
    io.addFile(METADATA_LOCATION, "[1]".getBytes(StandardCharsets.UTF_8));
    String malformed = "s3://bucket/db/t/metadata/00002.metadata.json";
    io.addFile(malformed, "{not json".getBytes(StandardCharsets.UTF_8));
    GravitinoGlueCatalog catalog = registrationCatalog(mock(TableOperations.class), io, false);

    // JSON that is not table metadata, and a file that is not JSON: the two shapes that
    // GlueCatalogOperations reports as invalid metadata.
    assertThrows(
        IllegalArgumentException.class,
        () -> catalog.openRegistration(IDENTIFIER, METADATA_LOCATION).readMetadata());
    RuntimeIOException notJson =
        assertThrows(
            RuntimeIOException.class,
            () -> catalog.openRegistration(IDENTIFIER, malformed).readMetadata());
    assertTrue(notJson.getCause() instanceof JsonProcessingException, notJson.toString());
  }

  @Test
  void testRegistrationReportsMetadataThatFailsIcebergChecksAsValidationException() {
    // Valid JSON whose schema has two fields named "dup_field": Iceberg's parser builds the schema
    // and refuses it with a ValidationException that names the field.
    String json =
        TableMetadataParser.toJson(metadataWithProperty("k", "v"))
            .replaceFirst("\"name\":\"id\"", "\"name\":\"dup_field\"")
            .replaceFirst(
                "\\{\"id\":1,\"name\":\"dup_field\",\"required\":true,\"type\":\"long\"\\}",
                "{\"id\":1,\"name\":\"dup_field\",\"required\":true,\"type\":\"long\"},"
                    + "{\"id\":2,\"name\":\"dup_field\",\"required\":true,\"type\":\"long\"}");
    InMemoryFileIO io = new InMemoryFileIO();
    io.addFile(METADATA_LOCATION, json.getBytes(StandardCharsets.UTF_8));
    GravitinoGlueCatalog catalog = registrationCatalog(mock(TableOperations.class), io, false);

    ValidationException invalid =
        assertThrows(
            ValidationException.class,
            () -> catalog.openRegistration(IDENTIFIER, METADATA_LOCATION).readMetadata());
    assertTrue(invalid.getMessage().contains("dup_field"), invalid.getMessage());
  }

  @Test
  void testOpeningARegistrationRefusesAnInvalidIdentifier() {
    TableOperations ops = mock(TableOperations.class);
    GravitinoGlueCatalog catalog =
        new GravitinoGlueCatalog() {
          @Override
          protected TableOperations newTableOps(TableIdentifier identifier) {
            return ops;
          }

          @Override
          protected boolean isValidIdentifier(TableIdentifier identifier) {
            return false;
          }
        };

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> catalog.openRegistration(IDENTIFIER, METADATA_LOCATION));
    assertTrue(e.getMessage().contains(IDENTIFIER.toString()), e.getMessage());
    verify(ops, never()).io();
  }

  private static TableMetadata metadataWithProperty(String key, String value) {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    return TableMetadata.newTableMetadata(
        schema, PartitionSpec.unpartitioned(), "s3://bucket/db/t", Map.of(key, value));
  }

  private static GravitinoGlueCatalog registrationCatalog(
      TableOperations ops, FileIO io, boolean tableExists) {
    when(ops.io()).thenReturn(io);
    return new GravitinoGlueCatalog() {
      @Override
      protected TableOperations newTableOps(TableIdentifier identifier) {
        return ops;
      }

      @Override
      public boolean tableExists(TableIdentifier identifier) {
        return tableExists;
      }

      // Name validation reads the AWS properties of an initialized catalog.
      @Override
      protected boolean isValidIdentifier(TableIdentifier identifier) {
        return true;
      }
    };
  }

  private static GravitinoGlueCatalog catalogWith(TableOperations ops, FileIO io) {
    when(ops.io()).thenReturn(io);
    return new GravitinoGlueCatalog() {
      @Override
      protected TableOperations newTableOps(TableIdentifier identifier) {
        return ops;
      }
    };
  }
}

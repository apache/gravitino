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

import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.FilesetLocation;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

public class TestFilesetLocationOverlapChecker {

  private static final NameIdentifier CATALOG = NameIdentifier.of("m", "c");

  private static final NameIdentifier SCHEMA = NameIdentifier.of("m", "c", "s");

  @ParameterizedTest
  @CsvSource({
    "s3://b/data, s3://b/data",
    "s3://b/data, s3a://b/data/inner",
    "s3://b/data/inner, s3://b/data",
    "s3://b/data/inner, s3://b",
    "s3://b, s3://b/data"
  })
  void testCascadeFindsOverlapInEveryDirection(String inScope, String outside) throws IOException {
    EntityStore store =
        store(
            location("s", "dropped", Fileset.Type.MANAGED, inScope),
            location("other", "kept", Fileset.Type.EXTERNAL, outside));

    FilesetLocationInUseException refusal =
        Assertions.assertThrows(
            FilesetLocationInUseException.class,
            () -> new FilesetLocationOverlapChecker(store).checkCascadeDrop(SCHEMA));

    Assertions.assertEquals(
        List.of(NameIdentifier.of("m", "c", "other", "kept")), refusal.conflictingFilesets());
  }

  @Test
  void testCascadeIgnoresHarmlessOverlaps() throws IOException {
    EntityStore store =
        store(
            location("s", "external", Fileset.Type.EXTERNAL, "s3://b/external"),
            location("s", "external2", Fileset.Type.EXTERNAL, "s3://b/external/nested"),
            location("s", "managed", Fileset.Type.MANAGED, "s3://b/data"),
            location("s", "nested", Fileset.Type.MANAGED, "s3://b/data/nested"),
            location("other", "overExternal", Fileset.Type.MANAGED, "s3://b/external/inner"),
            location("other", "sibling", Fileset.Type.EXTERNAL, "s3://b/dataset"),
            location("other", "elsewhere", Fileset.Type.EXTERNAL, "s3://c/data"));

    Assertions.assertDoesNotThrow(
        () -> new FilesetLocationOverlapChecker(store).checkCascadeDrop(SCHEMA));
  }

  @ParameterizedTest
  @CsvSource({
    "s3://b/data, s3://b/data",
    "s3://b/data, s3a://b/data/inner",
    "s3://b/data/inner, s3://b/data"
  })
  void testExternalInTheScopeRefusesTheDrop(String managed, String external) throws IOException {
    FilesetLocation dropped = location("s", "dropped", Fileset.Type.MANAGED, managed);
    EntityStore store = store(dropped, location("s", "kept", Fileset.Type.EXTERNAL, external));
    FilesetLocationOverlapChecker checker = new FilesetLocationOverlapChecker(store);
    List<NameIdentifier> kept = List.of(NameIdentifier.of("m", "c", "s", "kept"));

    for (NameIdentifier container : List.of(SCHEMA, CATALOG)) {
      try (FilesetDropScope scope = FilesetDropScope.enter(container)) {
        Assertions.assertEquals(
            kept,
            Assertions.assertThrows(
                    FilesetLocationInUseException.class, () -> checker.checkCascadeDrop(container))
                .conflictingFilesets());
        // The check of each fileset applies the same rule.
        Assertions.assertEquals(
            kept,
            Assertions.assertThrows(
                    FilesetLocationInUseException.class,
                    () -> checker.checkDrop(dropped.filesetIdent(), entity(dropped)))
                .conflictingFilesets());
      }
    }

    try (FilesetDropScope scope = FilesetDropScope.enter(NameIdentifier.of("m"))) {
      Assertions.assertDoesNotThrow(() -> checker.checkCascadeDrop(SCHEMA));
      Assertions.assertDoesNotThrow(
          () -> checker.checkDrop(dropped.filesetIdent(), entity(dropped)));
    }
  }

  @Test
  void testDropAfterPreCheckRefusesANewExternalInTheScope() throws IOException {
    FilesetLocation dropped = location("s", "dropped", Fileset.Type.MANAGED, "s3://b/data");
    List<FilesetLocation> rows = new ArrayList<>(List.of(withRowId(1, dropped)));
    EntityStore store = store(rows);
    FilesetLocationOverlapChecker checker = new FilesetLocationOverlapChecker(store);

    try (FilesetDropScope scope = FilesetDropScope.enter(SCHEMA)) {
      checker.checkCascadeDrop(SCHEMA);
      rows.add(withRowId(2, location("s", "managed", Fileset.Type.MANAGED, "s3://b/data/managed")));
      Assertions.assertDoesNotThrow(
          () -> checker.checkDrop(dropped.filesetIdent(), entity(dropped)));
      rows.add(withRowId(3, location("s", "late", Fileset.Type.EXTERNAL, "s3://b/data/late")));

      FilesetLocationInUseException refusal =
          Assertions.assertThrows(
              FilesetLocationInUseException.class,
              () -> checker.checkDrop(dropped.filesetIdent(), entity(dropped)));
      Assertions.assertEquals(
          List.of(NameIdentifier.of("m", "c", "s", "late")), refusal.conflictingFilesets());
    }
  }

  @Test
  void testCascadeReadsEveryPage() throws IOException {
    List<FilesetLocation> locations = new ArrayList<>();
    for (int i = 0; i < 2500; i++) {
      locations.add(location("s", "f" + i, Fileset.Type.MANAGED, "s3://b/s/f" + i));
    }
    locations.add(location("other", "kept", Fileset.Type.EXTERNAL, "s3://b/s/f2499/inner"));
    EntityStore store = store(locations.toArray(new FilesetLocation[0]));

    FilesetLocationInUseException refusal =
        Assertions.assertThrows(
            FilesetLocationInUseException.class,
            () -> new FilesetLocationOverlapChecker(store).checkCascadeDrop(SCHEMA));

    Assertions.assertEquals(1, refusal.conflictingFilesets().size());
  }

  @Test
  void testOuterScopeWins() throws IOException {
    EntityStore store =
        store(
            location("s", "dropped", Fileset.Type.MANAGED, "s3://b/data"),
            location("other", "kept", Fileset.Type.MANAGED, "s3://b/data/inner"));
    FilesetLocationOverlapChecker checker = new FilesetLocationOverlapChecker(store);

    try (FilesetDropScope outer = FilesetDropScope.enter(CATALOG)) {
      try (FilesetDropScope inner = FilesetDropScope.enter(SCHEMA)) {
        Assertions.assertDoesNotThrow(() -> checker.checkCascadeDrop(SCHEMA));
      }
      Assertions.assertTrue(FilesetDropScope.enclosing(SCHEMA).isPresent());
      Assertions.assertFalse(
          FilesetDropScope.enclosing(NameIdentifier.of("m", "another")).isPresent());
    }

    Assertions.assertFalse(FilesetDropScope.enclosing(SCHEMA).isPresent());
    Assertions.assertThrows(
        FilesetLocationInUseException.class, () -> checker.checkCascadeDrop(SCHEMA));
  }

  @Test
  void testDropAfterPreCheckReadsNothingWithoutNewLocations() throws IOException {
    FilesetLocation dropped = location("s", "dropped", Fileset.Type.MANAGED, "s3://b/data");
    EntityStore store = store(dropped);
    FilesetLocationOverlapChecker checker = new FilesetLocationOverlapChecker(store);

    try (FilesetDropScope scope = FilesetDropScope.enter(SCHEMA)) {
      checker.checkCascadeDrop(SCHEMA);
      Mockito.clearInvocations(store);
      checker.checkDrop(dropped.filesetIdent(), entity(dropped));
    }

    Mockito.verify(store).getMaxFilesetLocationRowId();
    Mockito.verifyNoMoreInteractions(store);
  }

  @Test
  void testDropAfterPreCheckReadsTheNewLocations() throws IOException {
    FilesetLocation dropped = location("s", "dropped", Fileset.Type.MANAGED, "s3://b/data");
    List<FilesetLocation> rows = new ArrayList<>(List.of(withRowId(1, dropped)));
    EntityStore store = store(rows);
    FilesetLocationOverlapChecker checker = new FilesetLocationOverlapChecker(store);

    try (FilesetDropScope scope = FilesetDropScope.enter(SCHEMA)) {
      checker.checkCascadeDrop(SCHEMA);
      rows.add(
          withRowId(
              2, location("other", "late", Fileset.Type.EXTERNAL, "s3://b/data/registeredLater")));
      Mockito.clearInvocations(store);

      FilesetLocationInUseException refusal =
          Assertions.assertThrows(
              FilesetLocationInUseException.class,
              () -> checker.checkDrop(dropped.filesetIdent(), entity(dropped)));
      Assertions.assertEquals(
          List.of(NameIdentifier.of("m", "c", "other", "late")), refusal.conflictingFilesets());
    }

    Mockito.verify(store).listFilesetLocations("m", null, null, 1L, 1000);
    Mockito.verify(store, Mockito.never()).listFilesetLocationsByPath(Mockito.any(), Mockito.any());
  }

  @Test
  void testDropWithoutPreCheckReadsByPath() throws IOException {
    FilesetLocation dropped = location("s", "dropped", Fileset.Type.MANAGED, "s3://b/data");
    FilesetLocation external = location("s", "converted", Fileset.Type.EXTERNAL, "s3://b/x");
    EntityStore store = store(dropped, external);
    FilesetLocationOverlapChecker checker = new FilesetLocationOverlapChecker(store);

    // A single drop.
    checker.checkDrop(dropped.filesetIdent(), entity(dropped));
    // A scope whose pre-check did not run.
    try (FilesetDropScope scope = FilesetDropScope.enter(SCHEMA)) {
      checker.checkDrop(dropped.filesetIdent(), entity(dropped));
    }
    // A pre-check of a narrower container than the scope.
    try (FilesetDropScope scope = FilesetDropScope.enter(CATALOG)) {
      checker.checkCascadeDrop(SCHEMA);
      checker.checkDrop(dropped.filesetIdent(), entity(dropped));
    }
    // A fileset that was EXTERNAL during the pre-check, so it was not compared.
    try (FilesetDropScope scope = FilesetDropScope.enter(SCHEMA)) {
      checker.checkCascadeDrop(SCHEMA);
      checker.checkDrop(external.filesetIdent(), entity(external));
    }

    Mockito.verify(store, Mockito.times(4))
        .listFilesetLocationsByPath(Mockito.eq("m"), Mockito.any());
  }

  @Test
  void testRenderedExceptionDoesNotNameTheFilesets() throws Exception {
    FilesetLocationInUseException refusal =
        new FilesetLocationInUseException(
            List.of(NameIdentifier.of("secretMetalake", "secretCatalog", "secretSchema", "f")));
    StringWriter stackTrace = new StringWriter();
    refusal.printStackTrace(new PrintWriter(stackTrace, true));

    Assertions.assertFalse(refusal.getMessage().contains("secret"));
    Assertions.assertFalse(refusal.toString().contains("secret"));
    Assertions.assertFalse(stackTrace.toString().contains("secret"));
    Assertions.assertTrue(refusal.getMessage().contains("1 other fileset"));
    Assertions.assertTrue(refusal.getMessage().endsWith(FilesetLocationInUseException.RESOLUTION));

    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
      output.writeObject(refusal);
    }
    try (ObjectInputStream input =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      FilesetLocationInUseException copy = (FilesetLocationInUseException) input.readObject();
      Assertions.assertEquals(List.of(), copy.conflictingFilesets());
    }
  }

  @Test
  void testOverlapRejectionDoesNotNameTheFilesets() {
    FilesetLocationOverlapException rejection =
        new FilesetLocationOverlapException(
            List.of(NameIdentifier.of("secretMetalake", "secretCatalog", "secretSchema", "f")));
    StringWriter stackTrace = new StringWriter();
    rejection.printStackTrace(new PrintWriter(stackTrace, true));

    Assertions.assertFalse(stackTrace.toString().contains("secret"), stackTrace.toString());
    Assertions.assertTrue(rejection.getMessage().contains("1 other fileset"));
    Assertions.assertTrue(
        rejection.getMessage().endsWith(FilesetLocationOverlapException.RESOLUTION));
  }

  private static FilesetEntity entity(FilesetLocation location) {
    FilesetEntity entity = Mockito.mock(FilesetEntity.class);
    Mockito.when(entity.id()).thenReturn(location.filesetId());
    Mockito.when(entity.storageLocations())
        .thenReturn(ImmutableMap.of("default", location.location()));
    return entity;
  }

  private static FilesetLocation location(
      String schema, String name, Fileset.Type type, String path) {
    NameIdentifier ident = NameIdentifier.of("m", "c", schema, name);
    return new FilesetLocation(0, ident.toString().hashCode(), ident, type, path);
  }

  private static FilesetLocation withRowId(long rowId, FilesetLocation location) {
    return new FilesetLocation(
        rowId,
        location.filesetId(),
        location.filesetIdent(),
        location.filesetType(),
        location.location());
  }

  private static EntityStore store(FilesetLocation... locations) throws IOException {
    List<FilesetLocation> rows = new ArrayList<>();
    for (int i = 0; i < locations.length; i++) {
      rows.add(withRowId(i + 1, locations[i]));
    }
    return store(rows);
  }

  /** A store over the rows, which can be added to later. */
  private static EntityStore store(List<FilesetLocation> rows) throws IOException {
    EntityStore store = Mockito.mock(EntityStore.class);
    Mockito.when(store.getMaxFilesetLocationRowId())
        .thenAnswer(invocation -> rows.stream().mapToLong(FilesetLocation::rowId).max().orElse(0));
    Mockito.when(
            store.listFilesetLocations(
                Mockito.eq("m"), Mockito.any(), Mockito.any(), Mockito.anyLong(), Mockito.anyInt()))
        .thenAnswer(
            invocation -> {
              String catalog = invocation.getArgument(1);
              String schema = invocation.getArgument(2);
              long afterRowId = invocation.getArgument(3);
              int limit = invocation.getArgument(4);
              return rows.stream()
                  .filter(row -> row.rowId() > afterRowId)
                  .filter(
                      row ->
                          catalog == null
                              || row.filesetIdent().namespace().level(1).equals(catalog))
                  .filter(
                      row ->
                          schema == null || row.filesetIdent().namespace().level(2).equals(schema))
                  .limit(limit)
                  .collect(Collectors.toList());
            });
    // The checker compares the paths itself, so the store may return more than the candidates.
    Mockito.when(store.listFilesetLocationsByPath(Mockito.eq("m"), Mockito.any()))
        .thenAnswer(invocation -> new ArrayList<>(rows));
    return store;
  }
}

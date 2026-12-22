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

import static org.apache.gravitino.Configs.TREE_LOCK_CLEAN_INTERVAL;
import static org.apache.gravitino.Configs.TREE_LOCK_MAX_NODE_IN_MEMORY;
import static org.apache.gravitino.Configs.TREE_LOCK_MIN_NODE_IN_MEMORY;
import static org.apache.gravitino.semantic.CustomExtension.GRAVITINO_PROPERTIES_VENDOR;
import static org.apache.gravitino.semantic.OssieVersion.DEFAULT_VERSION;
import static org.apache.gravitino.semantic.SemanticModel.PROPERTY_OSSIE_VERSION;
import static org.apache.gravitino.semantic.SemanticModelTestUtils.sources;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.IllegalSemanticModelException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelException;
import org.apache.gravitino.exceptions.SemanticModelAlreadyExistsException;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.semantic.CustomExtension;
import org.apache.gravitino.semantic.Dataset;
import org.apache.gravitino.semantic.DialectExpression;
import org.apache.gravitino.semantic.Dialects;
import org.apache.gravitino.semantic.Expression;
import org.apache.gravitino.semantic.Field;
import org.apache.gravitino.semantic.OssieDocument;
import org.apache.gravitino.semantic.OssieFormat;
import org.apache.gravitino.semantic.Relationship;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelSourceUpdate;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.memory.TestMemoryEntityStore.InMemoryEntityStore;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

public class TestSemanticModelOperationDispatcher {

  private static final String METALAKE = "metalake";
  private static final NameIdentifier METADATA_CATALOG_IDENT =
      NameIdentifier.of(METALAKE, "metadata_catalog");
  private static final Namespace NAMESPACE =
      Namespace.of(METALAKE, "metadata_catalog", "semantic_schema");
  private static final NameIdentifier SCHEMA_IDENT = NameIdentifier.of(NAMESPACE.levels());
  private static final NameIdentifier MODEL_IDENT = NameIdentifier.of(NAMESPACE, "sales_model");

  private CatalogManager catalogManager;
  private SchemaDispatcher schemaDispatcher;
  private InMemoryEntityStore store;
  private SemanticModelOperationDispatcher dispatcher;

  @BeforeAll
  public static void initializeLockManager() throws IllegalAccessException {
    Config config = mock(Config.class);
    doReturn(100000L).when(config).get(TREE_LOCK_MAX_NODE_IN_MEMORY);
    doReturn(1000L).when(config).get(TREE_LOCK_MIN_NODE_IN_MEMORY);
    doReturn(36000L).when(config).get(TREE_LOCK_CLEAN_INTERVAL);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);
  }

  @BeforeEach
  public void setUp() throws Exception {
    catalogManager = mock(CatalogManager.class);
    schemaDispatcher = mock(SchemaDispatcher.class);
    store = new InMemoryEntityStore();

    Catalog catalog = mock(Catalog.class);
    when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(catalogManager.loadCatalog(METADATA_CATALOG_IDENT)).thenReturn(catalog);
    when(schemaDispatcher.loadSchema(SCHEMA_IDENT)).thenReturn(mock(Schema.class));
    when(schemaDispatcher.schemaExists(SCHEMA_IDENT)).thenReturn(true);

    dispatcher =
        new SemanticModelOperationDispatcher(
            catalogManager,
            schemaDispatcher,
            store,
            new RandomIdGenerator(),
            mock(SecretManager.class));
  }

  @Test
  public void testCreateThenLoadWithoutCatalogBackedSourceValidation() {
    SemanticModel created =
        dispatcher.createSemanticModel(
            MODEL_IDENT, "Sales", validDefinition(), Map.of(), sources(validDefinition()));

    assertEquals("sales_model", created.name());
    assertEquals(2, created.definition().datasets().length);
    assertEquals(DEFAULT_VERSION, created.properties().get(PROPERTY_OSSIE_VERSION));
    assertSame(created, dispatcher.loadSemanticModel(MODEL_IDENT));
  }

  @Test
  public void testCreatePreservesExplicitOssieVersion() {
    SemanticModel created =
        dispatcher.createSemanticModel(
            MODEL_IDENT,
            "Sales",
            validDefinition(),
            Map.of(PROPERTY_OSSIE_VERSION, "future-version"),
            sources(validDefinition()));

    assertEquals("future-version", created.properties().get(PROPERTY_OSSIE_VERSION));
  }

  @Test
  public void testCreateRejectsBlankOssieVersionBeforeCatalogLookup() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            dispatcher.createSemanticModel(
                MODEL_IDENT,
                null,
                validDefinition(),
                Map.of(PROPERTY_OSSIE_VERSION, " "),
                sources(validDefinition())));
    verify(catalogManager, never()).loadCatalog(METADATA_CATALOG_IDENT);
  }

  @Test
  public void testCreateRejectsReservedPropertiesExtensionWithoutPersisting() {
    IllegalSemanticModelException exception =
        assertThrows(
            IllegalSemanticModelException.class,
            () ->
                dispatcher.createSemanticModel(
                    MODEL_IDENT,
                    "Sales",
                    definitionWithReservedExtension(),
                    Map.of(),
                    sources(definitionWithReservedExtension())));

    assertTrue(exception.getMessage().contains("reserved for Gravitino properties"));
    assertFalse(dispatcher.semanticModelExists(MODEL_IDENT));
  }

  @Test
  public void testReplaceRejectsReservedPropertiesExtensionWithoutPersistingOtherChanges() {
    SemanticModel original =
        dispatcher.createSemanticModel(
            MODEL_IDENT,
            "Original",
            validDefinition(),
            Map.of("owner", "sales"),
            sources(validDefinition()));

    IllegalSemanticModelException exception =
        assertThrows(
            IllegalSemanticModelException.class,
            () ->
                dispatcher.alterSemanticModel(
                    MODEL_IDENT,
                    1,
                    sources(definitionWithReservedExtension()),
                    SemanticModelChange.updateComment("Must not persist"),
                    SemanticModelChange.setProperty("owner", "changed"),
                    SemanticModelChange.replaceDefinition(definitionWithReservedExtension())));

    assertTrue(exception.getMessage().contains("reserved for Gravitino properties"));
    SemanticModel loaded = dispatcher.loadSemanticModel(MODEL_IDENT);
    assertEquals(original.comment(), loaded.comment());
    assertEquals(original.properties(), loaded.properties());
    assertEquals(original.definition(), loaded.definition());
  }

  @Test
  public void testAlterRejectsBlankOssieVersionBeforeCatalogLookup() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            dispatcher.alterSemanticModel(
                MODEL_IDENT,
                SemanticModelSourceUpdate.preserve(),
                SemanticModelChange.setProperty(PROPERTY_OSSIE_VERSION, " ")));
    verify(catalogManager, never()).loadCatalog(METADATA_CATALOG_IDENT);
  }

  @Test
  public void testAlterCanRemoveOssieVersion() {
    dispatcher.createSemanticModel(
        MODEL_IDENT,
        "Sales",
        validDefinition(),
        Map.of(PROPERTY_OSSIE_VERSION, "future-version"),
        sources(validDefinition()));

    SemanticModel altered =
        dispatcher.alterSemanticModel(
            MODEL_IDENT,
            SemanticModelSourceUpdate.preserve(),
            SemanticModelChange.removeProperty(PROPERTY_OSSIE_VERSION));

    assertFalse(altered.properties().containsKey(PROPERTY_OSSIE_VERSION));
  }

  @Test
  public void testSchemaFailureRemainsTyped() {
    when(schemaDispatcher.loadSchema(SCHEMA_IDENT))
        .thenThrow(new NoSuchSchemaException("Schema does not exist"));
    assertThrows(
        NoSuchSchemaException.class,
        () ->
            dispatcher.createSemanticModel(
                MODEL_IDENT, null, validDefinition(), Map.of(), sources(validDefinition())));
    assertFalse(dispatcher.semanticModelExists(MODEL_IDENT));
  }

  @Test
  public void testNonRelationalCatalogIsRejectedBeforeSchemaLookup() {
    Catalog catalog = mock(Catalog.class);
    when(catalog.type()).thenReturn(Catalog.Type.FILESET);
    when(catalogManager.loadCatalog(METADATA_CATALOG_IDENT)).thenReturn(catalog);

    assertThrows(
        UnsupportedOperationException.class, () -> dispatcher.listSemanticModels(NAMESPACE));
    verify(schemaDispatcher, never()).loadSchema(SCHEMA_IDENT);
  }

  @Test
  public void testListAlterAndDropLifecycleWithDefinitionValidation() {
    dispatcher.createSemanticModel(
        MODEL_IDENT, "Original", validDefinition(), Map.of(), sources(validDefinition()));

    SemanticModel propertyUpdated =
        dispatcher.alterSemanticModel(
            MODEL_IDENT,
            SemanticModelSourceUpdate.preserve(),
            SemanticModelChange.setProperty("owner", "analytics"));
    SemanticModel renamed =
        dispatcher.alterSemanticModel(
            MODEL_IDENT,
            SemanticModelSourceUpdate.preserve(),
            SemanticModelChange.rename("renamed_sales_model"));
    NameIdentifier renamedIdent = NameIdentifier.of(NAMESPACE, renamed.name());
    SemanticModel updated =
        dispatcher.alterSemanticModel(
            renamedIdent,
            SemanticModelSourceUpdate.preserve(),
            SemanticModelChange.updateComment("Updated"));
    assertEquals(
        Map.of("owner", "analytics", PROPERTY_OSSIE_VERSION, DEFAULT_VERSION),
        propertyUpdated.properties());
    assertEquals("Updated", updated.comment());

    SemanticModel replaced =
        dispatcher.alterSemanticModel(
            renamedIdent,
            updated.revision(),
            sources(validDefinition()),
            SemanticModelChange.replaceDefinition(validDefinition()));
    assertEquals(2, replaced.definition().datasets().length);
    assertArrayEquals(
        new NameIdentifier[] {renamedIdent}, dispatcher.listSemanticModels(NAMESPACE));
    assertTrue(dispatcher.dropSemanticModel(renamedIdent));
    assertFalse(dispatcher.dropSemanticModel(renamedIdent));
  }

  @Test
  public void testMoveToMissingSchemaIsRejectedBeforePersistence() {
    SemanticModel created =
        dispatcher.createSemanticModel(
            MODEL_IDENT, "Original", validDefinition(), Map.of(), sources(validDefinition()));

    NoSuchSchemaException exception =
        assertThrows(
            NoSuchSchemaException.class,
            () ->
                dispatcher.alterSemanticModel(
                    MODEL_IDENT,
                    SemanticModelSourceUpdate.preserve(),
                    SemanticModelChange.rename("moved_model", "missing_schema")));
    assertTrue(exception.getMessage().contains("missing_schema"));
    assertEquals(created, dispatcher.loadSemanticModel(MODEL_IDENT));
  }

  @Test
  public void testRejectedDefinitionReplacementDoesNotPersistOtherChanges() {
    SemanticModel original =
        dispatcher.createSemanticModel(
            MODEL_IDENT,
            "Original",
            validDefinition(),
            Map.of("owner", "sales"),
            sources(validDefinition()));

    SemanticModelDefinition invalidReplacement =
        SemanticModelDefinition.builder()
            .withDatasets(
                new Dataset[] {
                  dataset("duplicate", "orders", null, null),
                  dataset("duplicate", "customers", null, null)
                })
            .withRelationships(new Relationship[0])
            .build();

    assertThrows(
        IllegalSemanticModelException.class,
        () ->
            dispatcher.alterSemanticModel(
                MODEL_IDENT,
                1,
                sources(invalidReplacement),
                SemanticModelChange.updateComment("Must not persist"),
                SemanticModelChange.setProperty("owner", "changed"),
                SemanticModelChange.replaceDefinition(invalidReplacement)));

    SemanticModel loaded = dispatcher.loadSemanticModel(MODEL_IDENT);
    assertEquals(original.name(), loaded.name());
    assertEquals(original.comment(), loaded.comment());
    assertEquals(original.properties(), loaded.properties());
    assertEquals(original.definition(), loaded.definition());
    assertFalse(dispatcher.semanticModelExists(NameIdentifier.of(NAMESPACE, "must_not_persist")));
  }

  @Test
  public void testLifecycleMissingParentAndInvalidChangeSemantics() {
    assertThrows(
        IllegalSemanticModelException.class,
        () ->
            dispatcher.alterSemanticModel(
                MODEL_IDENT, SemanticModelSourceUpdate.preserve(), (SemanticModelChange[]) null));
    assertThrows(
        IllegalSemanticModelException.class,
        () -> dispatcher.alterSemanticModel(MODEL_IDENT, SemanticModelSourceUpdate.preserve()));

    when(schemaDispatcher.loadSchema(SCHEMA_IDENT))
        .thenThrow(new NoSuchSchemaException("Schema does not exist"));
    assertThrows(NoSuchSchemaException.class, () -> dispatcher.listSemanticModels(NAMESPACE));
    when(schemaDispatcher.schemaExists(SCHEMA_IDENT)).thenReturn(false);
    assertThrows(
        NoSuchSemanticModelException.class,
        () ->
            dispatcher.alterSemanticModel(
                MODEL_IDENT,
                SemanticModelSourceUpdate.preserve(),
                SemanticModelChange.updateComment("Missing")));
    assertFalse(dispatcher.dropSemanticModel(MODEL_IDENT));
  }

  @Test
  public void testNullDefinitionIsRejectedByValidator() {
    assertThrows(
        IllegalSemanticModelException.class,
        () -> dispatcher.createSemanticModel(MODEL_IDENT, null, null, Map.of(), sources(null)));
    assertFalse(dispatcher.semanticModelExists(MODEL_IDENT));
  }

  @Test
  public void testNullPropertiesAreRejectedBeforeCatalogLookup() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            dispatcher.createSemanticModel(
                MODEL_IDENT, null, validDefinition(), null, sources(validDefinition())));
    verify(catalogManager, never()).loadCatalog(METADATA_CATALOG_IDENT);
  }

  @ParameterizedTest
  @EnumSource(OssieFormat.class)
  public void testOssieExportImportRoundTrip(OssieFormat format) {
    CustomExtension ordinary =
        CustomExtension.builder()
            .withVendorName("GRAVITINO")
            .withData("{\"_apache_gravitino_interchange\":1}")
            .build();
    SemanticModelDefinition baseDefinition = validDefinition();
    SemanticModelDefinition definition =
        SemanticModelDefinition.builder()
            .withDatasets(baseDefinition.datasets())
            .withRelationships(baseDefinition.relationships())
            .withCustomExtensions(new CustomExtension[] {ordinary})
            .build();
    SemanticModel original =
        dispatcher.createSemanticModel(
            MODEL_IDENT,
            "Sales",
            definition,
            Map.of("domain", "sales", PROPERTY_OSSIE_VERSION, "future-version"),
            sources(definition));

    OssieDocument document = dispatcher.exportOssieDocument(MODEL_IDENT, format);
    assertEquals(format, document.format());
    assertThrows(
        SemanticModelAlreadyExistsException.class,
        () ->
            dispatcher.importOssieDocument(
                NAMESPACE, document, definitionToValidate -> sources(definitionToValidate)));
    assertSame(original, dispatcher.loadSemanticModel(MODEL_IDENT));

    assertTrue(dispatcher.dropSemanticModel(MODEL_IDENT));
    SemanticModel imported =
        dispatcher.importOssieDocument(
            NAMESPACE, document, definitionToValidate -> sources(definitionToValidate));
    assertEquals(original.name(), imported.name());
    assertEquals(original.comment(), imported.comment());
    assertEquals(original.definition(), imported.definition());
    assertEquals(original.properties(), imported.properties());
    assertSame(imported, dispatcher.loadSemanticModel(MODEL_IDENT));
  }

  @Test
  public void testParsedImportCreatesModelFromNativeValues() {
    SemanticModelDefinition definition = validDefinition();
    SemanticModel imported =
        dispatcher.importSemanticModel(
            MODEL_IDENT, "Sales", definition, Map.of("domain", "sales"), sources(definition));

    assertEquals(MODEL_IDENT.name(), imported.name());
    assertEquals("Sales", imported.comment());
    assertEquals(definition, imported.definition());
    assertEquals("sales", imported.properties().get("domain"));
    assertEquals(DEFAULT_VERSION, imported.properties().get(PROPERTY_OSSIE_VERSION));
    assertSame(imported, dispatcher.loadSemanticModel(MODEL_IDENT));
    assertThrows(
        SemanticModelAlreadyExistsException.class,
        () ->
            dispatcher.importSemanticModel(
                MODEL_IDENT, null, definition, Map.of(), sources(definition)));
  }

  @Test
  public void testOssieImportReusesDefinitionValidationWithoutPersisting() {
    OssieDocument invalid =
        OssieDocument.yaml(
            """
            version: 0.2.0.dev0
            name: sales_model
            datasets:
              - name: orders
                source: sales.mart.orders
            relationships:
              - name: orders_to_missing
                from: orders
                to: missing
                from_columns: [customer_id]
                to_columns: [customer_id]
            """);

    assertThrows(
        IllegalSemanticModelException.class,
        () ->
            dispatcher.importOssieDocument(NAMESPACE, invalid, definition -> sources(definition)));
    assertFalse(dispatcher.semanticModelExists(MODEL_IDENT));
  }

  @Test
  public void testImportSourceValidationRunsBeforePersistence() {
    AtomicInteger validations = new AtomicInteger();
    SemanticModel imported =
        dispatcher.importOssieDocument(
            NAMESPACE,
            ossieDocument(),
            definition -> {
              assertEquals("orders", definition.datasets()[0].name());
              assertFalse(dispatcher.semanticModelExists(MODEL_IDENT));
              validations.incrementAndGet();
              return sources(definition);
            });
    assertEquals(1, validations.get());
    assertSame(imported, dispatcher.loadSemanticModel(MODEL_IDENT));
  }

  @Test
  public void testImportSourceValidationFailureDoesNotPersist() {
    ForbiddenException denied = new ForbiddenException("source denied");
    assertSame(
        denied,
        assertThrows(
            ForbiddenException.class,
            () ->
                dispatcher.importOssieDocument(
                    NAMESPACE,
                    ossieDocument(),
                    definition -> {
                      throw denied;
                    })));
    assertFalse(dispatcher.semanticModelExists(MODEL_IDENT));
    verify(schemaDispatcher, never()).loadSchema(SCHEMA_IDENT);
  }

  @Test
  public void testOssieImportRejectsWrongFormatBeforeCatalogLookup() {
    assertThrows(
        IllegalSemanticModelException.class,
        () ->
            dispatcher.importOssieDocument(
                NAMESPACE,
                OssieDocument.json(ossieDocument().content()),
                definition -> sources(definition)));
    verify(catalogManager, never()).loadCatalog(METADATA_CATALOG_IDENT);
  }

  @Test
  public void testOssieOperationsPreserveMissingObjectErrors() {
    assertThrows(
        NoSuchSemanticModelException.class,
        () -> dispatcher.exportOssieDocument(MODEL_IDENT, OssieFormat.YAML));
    when(schemaDispatcher.loadSchema(SCHEMA_IDENT))
        .thenThrow(new NoSuchSchemaException("Schema does not exist"));
    assertThrows(
        NoSuchSchemaException.class,
        () ->
            dispatcher.importOssieDocument(
                NAMESPACE, ossieDocument(), definition -> sources(definition)));
  }

  private static OssieDocument ossieDocument() {
    return OssieDocument.yaml(
        """
        version: 0.2.0.dev0
        name: sales_model
        datasets:
          - name: orders
            source: sales.mart.orders
        """);
  }

  private static SemanticModelDefinition validDefinition() {
    Dataset orders =
        dataset(
            "orders",
            "orders",
            new String[] {"order_id"},
            new String[][] {{"customer_id"}},
            "order_id",
            "customer_id");
    Dataset customers =
        dataset(
            "customers", "customers", new String[] {"customer_id"}, new String[0][], "customer_id");
    Relationship relationship =
        Relationship.builder()
            .withName("orders_to_customers")
            .withFrom("orders")
            .withTo("customers")
            .withFromColumns(new String[] {"customer_id"})
            .withToColumns(new String[] {"customer_id"})
            .build();
    return SemanticModelDefinition.builder()
        .withDatasets(new Dataset[] {orders, customers})
        .withRelationships(new Relationship[] {relationship})
        .build();
  }

  private static SemanticModelDefinition definitionWithReservedExtension() {
    CustomExtension extension =
        CustomExtension.builder()
            .withVendorName(GRAVITINO_PROPERTIES_VENDOR)
            .withData("not JSON")
            .build();
    return SemanticModelDefinition.builder()
        .withDatasets(validDefinition().datasets())
        .withCustomExtensions(new CustomExtension[] {extension})
        .build();
  }

  private static Dataset dataset(
      String name,
      String source,
      String[] primaryKey,
      String[][] uniqueKeys,
      String... fieldNames) {
    Field[] fields = new Field[fieldNames.length];
    for (int index = 0; index < fieldNames.length; index++) {
      fields[index] = field(fieldNames[index]);
    }
    return Dataset.builder()
        .withName(name)
        .withSource(NameIdentifier.of("sales", "mart", source))
        .withPrimaryKey(primaryKey)
        .withUniqueKeys(uniqueKeys)
        .withFields(fields)
        .build();
  }

  private static Field field(String name) {
    return Field.builder()
        .withName(name)
        .withExpression(
            Expression.builder()
                .withDialects(
                    new DialectExpression[] {
                      DialectExpression.builder()
                          .withDialect(Dialects.ANSI_SQL)
                          .withExpression(name)
                          .build()
                    })
                .build())
        .build();
  }
}

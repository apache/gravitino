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

import static org.apache.gravitino.Catalog.Type.RELATIONAL;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY1;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY2;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY5_PREFIX;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.CatalogChange;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.memory.TestMemoryEntityStore;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class TestCatalogNormalizeDispatcher {
  private static final String NAME_RULE =
      "It must start with an ASCII letter, digit or underscore, and contain only ASCII letters,"
          + " digits, underscores and hyphens.";
  private static CatalogNormalizeDispatcher catalogNormalizeDispatcher;
  private static CatalogManager catalogManager;
  private static EntityStore entityStore;
  private static final String metalake = "metalake";
  private static final BaseMetalake metalakeEntity =
      BaseMetalake.builder()
          .withId(1L)
          .withName(metalake)
          .withAuditInfo(
              AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
          .withVersion(SchemaVersion.V_0_1)
          .build();

  @BeforeAll
  public static void setUp() throws IOException, IllegalAccessException {
    Config config = new Config(false) {};
    config.set(Configs.CATALOG_LOAD_ISOLATED, false);

    entityStore = new TestMemoryEntityStore.InMemoryEntityStore();
    entityStore.initialize(config);

    entityStore.put(metalakeEntity, true);

    catalogManager =
        new CatalogManager(config, entityStore, new RandomIdGenerator(), new SecretManager(config));
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);
    catalogManager = Mockito.spy(catalogManager);
    catalogNormalizeDispatcher = new CatalogNormalizeDispatcher(catalogManager);
  }

  @BeforeEach
  @AfterEach
  void reset() throws IOException {
    ((TestMemoryEntityStore.InMemoryEntityStore) entityStore).clear();
    entityStore.put(metalakeEntity, true);
  }

  @AfterAll
  public static void tearDown() throws Exception {
    if (entityStore != null) {
      entityStore.close();
      entityStore = null;
    }

    if (catalogManager != null) {
      catalogManager.close();
      catalogManager = null;
    }
  }

  @Test
  public void testNameSpec() {
    // Test for valid names
    String[] legalNames = {"catalog", "_catalog", "1_catalog", "_", "1", "a".repeat(64)};
    for (String legalName : legalNames) {
      NameIdentifier catalogIdent = NameIdentifier.of(metalake, legalName);
      Map<String, String> props =
          ImmutableMap.of(
              PROPERTY_KEY1,
              "value1",
              PROPERTY_KEY2,
              "value2",
              PROPERTY_KEY5_PREFIX + "1",
              "value3");
      Catalog catalog =
          catalogNormalizeDispatcher.createCatalog(catalogIdent, RELATIONAL, "test", null, props);
      Assertions.assertEquals(legalName, catalog.name());
    }

    // Test for illegal and reserved names
    NameIdentifier catalogIdent1 =
        NameIdentifier.of(metalake, MetadataObjects.METADATA_OBJECT_RESERVED_NAME);
    Exception exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                catalogNormalizeDispatcher.createCatalog(
                    catalogIdent1, RELATIONAL, "test", null, null));
    Assertions.assertEquals("The catalog name '*' is reserved.", exception.getMessage());

    String[] illegalNames = {
      "catalog/xxx",
      "catalog.xxx",
      "catalog xxx",
      "catalog(xxx)",
      "catalog@xxx",
      "catalog#xxx",
      "catalog$xxx",
      "catalog%xxx",
      "catalog^xxx",
      "catalog&xxx",
      "catalog*xxx",
      "catalog+xxx",
      "catalog=xxx",
      "catalog|xxx",
      "catalog\\xxx",
      "catalog`xxx",
      "catalog~xxx",
      "catalog!xxx",
      "catalog\"xxx",
      "catalog'xxx",
      "catalog<xxx",
      "catalog>xxx",
      "catalog,xxx",
      "catalog?xxx",
      "catalog:xxx",
      "catalog;xxx",
      "catalog[xxx",
      "catalog]xxx",
      "catalog{xxx",
      "catalog}xxx",
      "a".repeat(64) + "?"
    };
    for (String illegalName : illegalNames) {
      NameIdentifier catalogIdent2 = NameIdentifier.of(metalake, illegalName);
      exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  catalogNormalizeDispatcher.createCatalog(
                      catalogIdent2, RELATIONAL, "test", null, null));
      Assertions.assertEquals(
          "The catalog name '" + illegalName + "' is illegal. " + NAME_RULE,
          exception.getMessage());
    }
  }

  @Test
  void testCreateAndRenameReportNameLengthLimit() {
    String longName = "a".repeat(65);
    IllegalArgumentException createError =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                catalogNormalizeDispatcher.createCatalog(
                    NameIdentifier.of(metalake, longName), RELATIONAL, "test", null, null));
    Assertions.assertEquals(
        "The catalog name must not exceed 64 characters.", createError.getMessage());

    IllegalArgumentException renameError =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                catalogNormalizeDispatcher.alterCatalog(
                    NameIdentifier.of(metalake, "catalog"), CatalogChange.rename(longName)));
    Assertions.assertEquals(createError.getMessage(), renameError.getMessage());
  }

  @Test
  void testRenameCatalogRejectsDottedName() {
    NameIdentifier ident = NameIdentifier.of(metalake, "catalog");
    Mockito.clearInvocations(catalogManager);
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                catalogNormalizeDispatcher.alterCatalog(
                    ident, CatalogChange.rename("catalog.xxx")));
    Assertions.assertEquals(
        "The catalog name 'catalog.xxx' is illegal. " + NAME_RULE, exception.getMessage());
    Mockito.verify(catalogManager, Mockito.never())
        .alterCatalog(Mockito.eq(ident), Mockito.any(CatalogChange[].class));
  }

  @Test
  void testConnectionChangesValidateRenamedCatalogName() {
    NameIdentifier catalogIdent = NameIdentifier.of(metalake, "catalog");
    Mockito.clearInvocations(catalogManager);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            catalogNormalizeDispatcher.testConnection(
                catalogIdent, CatalogChange.rename("invalid/name")));
    Mockito.verify(catalogManager, Mockito.never())
        .testConnection(Mockito.eq(catalogIdent), Mockito.any(CatalogChange[].class));
  }
}

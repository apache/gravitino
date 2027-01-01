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
package org.apache.gravitino.server.web.rest;

import static org.apache.gravitino.Configs.CACHE_ENABLED;
import static org.apache.gravitino.Configs.ENABLE_AUTHORIZATION;
import static org.apache.gravitino.Configs.GRAVITINO_AUTHORIZATION_THREAD_POOL_SIZE;
import static org.apache.gravitino.Configs.TREE_LOCK_CLEAN_INTERVAL;
import static org.apache.gravitino.Configs.TREE_LOCK_MAX_NODE_IN_MEMORY;
import static org.apache.gravitino.Configs.TREE_LOCK_MIN_NODE_IN_MEMORY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.client.WebTarget;
import javax.ws.rs.core.Application;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.TestCatalog;
import org.apache.gravitino.authorization.AccessControlDispatcher;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.CatalogDispatcher;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.FilesetDispatcher;
import org.apache.gravitino.catalog.FilesetLocationInUseException;
import org.apache.gravitino.catalog.FilesetLocationOverlapException;
import org.apache.gravitino.catalog.SchemaDispatcher;
import org.apache.gravitino.catalog.SchemaOperationDispatcher;
import org.apache.gravitino.dto.requests.FilesetCreateRequest;
import org.apache.gravitino.dto.requests.FilesetUpdateRequest;
import org.apache.gravitino.dto.requests.FilesetUpdatesRequest;
import org.apache.gravitino.dto.responses.ErrorConstants;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.exceptions.CatalogNotInUseException;
import org.apache.gravitino.exceptions.InUseException;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.rest.RESTUtils;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.memory.TestMemoryEntityStore;
import org.glassfish.jersey.internal.inject.AbstractBinder;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.test.TestProperties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** The REST responses of drops that are refused because filesets share storage. */
public class TestFilesetOverlapRefusals extends BaseOperationsTest {

  private static class MockServletRequestFactory extends ServletRequestFactoryBase {
    @Override
    public HttpServletRequest get() {
      return mock(HttpServletRequest.class);
    }
  }

  private enum Write {
    CREATE,
    CONVERSION
  }

  private enum Drop {
    FILESET,
    SCHEMA,
    CATALOG
  }

  /** Grants of the caller, as "object full name:privilege". */
  private static final Set<String> GRANTS = new HashSet<>();

  private static Config config;

  private final FilesetDispatcher filesets = mock(FilesetDispatcher.class);
  private final SchemaDispatcher schemas = mock(SchemaDispatcher.class);
  private final CatalogDispatcher catalogs = mock(CatalogDispatcher.class);

  @BeforeAll
  public static void setup() throws IllegalAccessException {
    config = mock(Config.class);
    when(config.get(TREE_LOCK_MAX_NODE_IN_MEMORY)).thenReturn(100000L);
    when(config.get(TREE_LOCK_MIN_NODE_IN_MEMORY)).thenReturn(1000L);
    when(config.get(TREE_LOCK_CLEAN_INTERVAL)).thenReturn(36000L);
    when(config.get(CACHE_ENABLED)).thenReturn(false);
    when(config.get(GRAVITINO_AUTHORIZATION_THREAD_POOL_SIZE)).thenReturn(2);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", config, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);

    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.authorize(any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              Privilege.Name privilege = invocation.getArgument(3);
              return GRANTS.contains(object.fullName() + ":" + privilege);
            });
    FieldUtils.writeField(
        GravitinoAuthorizerProvider.getInstance(), "gravitinoAuthorizer", authorizer, true);
  }

  @AfterAll
  public static void tearDownAuthorizer() throws IllegalAccessException {
    FieldUtils.writeField(
        GravitinoAuthorizerProvider.getInstance(), "gravitinoAuthorizer", null, true);
  }

  @BeforeEach
  public void resetGrants() {
    GRANTS.clear();
    when(config.get(ENABLE_AUTHORIZATION)).thenReturn(true);
  }

  @Override
  protected Application configure() {
    try {
      forceSet(
          TestProperties.CONTAINER_PORT, String.valueOf(RESTUtils.findAvailablePort(2000, 3000)));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    ResourceConfig resourceConfig = new ResourceConfig();
    resourceConfig.register(FilesetOperations.class);
    resourceConfig.register(SchemaOperations.class);
    resourceConfig.register(CatalogOperations.class);
    resourceConfig.register(
        new AbstractBinder() {
          @Override
          protected void configure() {
            bind(filesets).to(FilesetDispatcher.class).ranked(2);
            bind(schemas).to(SchemaDispatcher.class).ranked(2);
            bind(catalogs).to(CatalogDispatcher.class).ranked(2);
            bindFactory(MockServletRequestFactory.class).to(HttpServletRequest.class);
          }
        });
    return resourceConfig;
  }

  @ParameterizedTest
  @EnumSource(Drop.class)
  public void testNamesAreHiddenFromACallerWithoutAccess(Drop drop) {
    NameIdentifier hidden = fileset("secretCatalog", "secretSchema", "secretFileset");
    // The caller can read the fileset, but can not use its catalog.
    GRANTS.add("secretCatalog.secretSchema:USE_SCHEMA");
    GRANTS.add("secretCatalog.secretSchema.secretFileset:READ_FILESET");

    String body = refusedDrop(drop, List.of(hidden));

    Assertions.assertFalse(body.contains("secret"), body);
    Assertions.assertTrue(body.contains("data of 1 other fileset(s)"), body);
    Assertions.assertTrue(body.contains("1 of them are not visible to you"), body);
    Assertions.assertTrue(body.contains("metalake owner"), body);
    Assertions.assertFalse(
        body.contains(FilesetLocationInUseException.class.getSimpleName()), body);
  }

  @ParameterizedTest
  @EnumSource(Drop.class)
  public void testNamesAreShownToACallerWithAccess(Drop drop) {
    grantLoad("c1", "s1", "kept");

    String body = refusedDrop(drop, List.of(fileset("c1", "s1", "kept")));

    Assertions.assertTrue(body.contains("locations: c1.s1.kept. "), body);
    Assertions.assertFalse(body.contains("not visible"), body);
    Assertions.assertTrue(body.contains("convert the MANAGED fileset to EXTERNAL"), body);
  }

  @Test
  public void testOnlyTheVisibleNamesAcrossCatalogsAreListed() {
    grantLoad("c1", "s1", "first");
    grantLoad("c2", "s2", "second");

    String body =
        refusedDrop(
            Drop.CATALOG,
            List.of(
                fileset("c2", "s2", "second"),
                fileset("secretCatalog", "secretSchema", "secretFileset"),
                fileset("c1", "s1", "first"),
                fileset("c1", "s1", "secretSibling")));

    Assertions.assertTrue(body.contains("locations: c1.s1.first, c2.s2.second. "), body);
    Assertions.assertTrue(body.contains("2 of them are not visible to you"), body);
    Assertions.assertFalse(body.contains("secret"), body);
  }

  @Test
  public void testListedNamesAreCapped() {
    when(config.get(ENABLE_AUTHORIZATION)).thenReturn(false);
    List<NameIdentifier> conflicts = new ArrayList<>();
    IntStream.range(0, 25)
        .forEach(i -> conflicts.add(fileset("c1", "s1", String.format("f%02d", i))));

    String body = refusedDrop(Drop.SCHEMA, conflicts);

    // Without authorization every fileset is visible.
    Assertions.assertTrue(body.contains("c1.s1.f09 and 15 more. "), body);
    Assertions.assertFalse(body.contains("c1.s1.f10"), body);
    Assertions.assertFalse(body.contains("not visible"), body);
  }

  @Test
  public void testRefusalSurvivesAFailedAccessCheck() {
    grantLoad("c1", "s1", "kept");

    // The name of the second fileset can not be checked, so the check of its schema fails.
    String body =
        refusedDrop(
            Drop.FILESET,
            List.of(fileset("c1", "s1", "kept"), fileset("c2", "s1", "secret.dotted")));

    Assertions.assertTrue(body.contains("locations: c1.s1.kept. "), body);
    Assertions.assertTrue(body.contains("1 of them are not visible to you"), body);
    Assertions.assertFalse(body.contains("secret"), body);
  }

  @Test
  public void testNamesInADisabledCatalogAreShownWithTheEntityCache() throws Exception {
    Config catalogConfig = new Config(false) {};
    catalogConfig.set(Configs.CATALOG_LOAD_ISOLATED, false);
    EntityStore store = spy(new TestMemoryEntityStore.InMemoryEntityStore());
    store.initialize(catalogConfig);
    store.put(
        BaseMetalake.builder()
            .withId(1L)
            .withName("m")
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .withVersion(SchemaVersion.V_0_1)
            .build(),
        false);
    SecretManager secretManager = new SecretManager(catalogConfig);
    CatalogManager catalogManager =
        new CatalogManager(catalogConfig, store, new RandomIdGenerator(), secretManager);
    SchemaDispatcher schemaDispatcher =
        new SchemaOperationDispatcher(
            catalogManager, store, new RandomIdGenerator(), secretManager);
    GravitinoEnv env = GravitinoEnv.getInstance();
    Map<String, Object> fields =
        ImmutableMap.of(
            "entityStore",
            store,
            "internalSchemaDispatcher",
            schemaDispatcher,
            "internalAccessControlDispatcher",
            mock(AccessControlDispatcher.class));
    Map<String, Object> previous = new HashMap<>();
    try {
      for (Map.Entry<String, Object> field : fields.entrySet()) {
        previous.put(field.getKey(), FieldUtils.readField(env, field.getKey(), true));
        FieldUtils.writeField(env, field.getKey(), field.getValue(), true);
      }
      NameIdentifier catalog = NameIdentifier.of("m", "c1");
      catalogManager.createCatalog(
          catalog,
          Catalog.Type.RELATIONAL,
          "test",
          "comment",
          ImmutableMap.of(
              TestCatalog.PROPERTY_KEY1,
              "value1",
              TestCatalog.PROPERTY_KEY2,
              "value2",
              TestCatalog.PROPERTY_KEY5_PREFIX + "1",
              "value3"));
      catalogManager.disableCatalog(catalog);
      // Looking up a schema of the catalog, as preloading would do, is refused now.
      Assertions.assertThrows(
          CatalogNotInUseException.class,
          () -> schemaDispatcher.schemaExists(NameIdentifier.of("m", "c1", "s1")));
      when(config.get(CACHE_ENABLED)).thenReturn(true);
      grantLoad("c1", "s1", "kept");

      String body = refusedDrop(Drop.FILESET, List.of(fileset("c1", "s1", "kept")));

      Assertions.assertTrue(body.contains("locations: c1.s1.kept. "), body);
      // The access check did preload the filesets, without looking at their catalog.
      verify(store)
          .batchGet(
              List.of(fileset("c1", "s1", "kept")), Entity.EntityType.FILESET, FilesetEntity.class);
    } finally {
      when(config.get(CACHE_ENABLED)).thenReturn(false);
      for (Map.Entry<String, Object> field : previous.entrySet()) {
        FieldUtils.writeField(env, field.getKey(), field.getValue(), true);
      }
      catalogManager.close();
      secretManager.close();
      store.close();
    }
  }

  @ParameterizedTest
  @EnumSource(Write.class)
  public void testRejectedWritesDoNotNameWhatTheCallerCannotSee(Write write) {
    grantLoad("c1", "s1", "kept");

    String body =
        rejectedWrite(
            write,
            List.of(
                fileset("c1", "s1", "kept"),
                fileset("secretCatalog", "secretSchema", "secretFileset")));

    Assertions.assertTrue(body.contains("of 2 other fileset(s): c1.s1.kept. "), body);
    Assertions.assertTrue(body.contains("1 of them are not visible to you"), body);
    Assertions.assertTrue(body.contains(FilesetLocationOverlapException.RESOLUTION), body);
    Assertions.assertFalse(body.contains("secret"), body);
    Assertions.assertFalse(
        body.contains(FilesetLocationOverlapException.class.getSimpleName()), body);
  }

  private String rejectedWrite(Write write, List<NameIdentifier> overlaps) {
    FilesetLocationOverlapException rejection = new FilesetLocationOverlapException(overlaps);
    Response response;
    if (write == Write.CREATE) {
      doThrow(rejection)
          .when(filesets)
          .createMultipleLocationFileset(any(), any(), any(), any(), any(), any(), any());
      response =
          target("/metalakes/m/catalogs/c/schemas/s/filesets")
              .request(MediaType.APPLICATION_JSON_TYPE)
              .accept("application/vnd.gravitino.v1+json")
              .post(
                  javax.ws.rs.client.Entity.entity(
                      FilesetCreateRequest.builder()
                          .name("created")
                          .storageLocation("s3://bucket/data")
                          .build(),
                      MediaType.APPLICATION_JSON_TYPE));
    } else {
      doThrow(rejection).when(filesets).alterFileset(any(), any());
      response =
          target("/metalakes/m/catalogs/c/schemas/s/filesets/converted")
              .request(MediaType.APPLICATION_JSON_TYPE)
              .accept("application/vnd.gravitino.v1+json")
              .put(
                  javax.ws.rs.client.Entity.entity(
                      new FilesetUpdatesRequest(
                          List.of(
                              new FilesetUpdateRequest.UpdateFilesetTypeRequest(
                                  Fileset.Type.MANAGED))),
                      MediaType.APPLICATION_JSON_TYPE));
    }
    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
    response.bufferEntity();
    ErrorResponse error = response.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, error.getCode());
    Assertions.assertEquals(IllegalArgumentException.class.getSimpleName(), error.getType());
    Assertions.assertNotNull(error.getStack());
    return response.readEntity(String.class);
  }

  private String refusedDrop(Drop drop, List<NameIdentifier> conflicts) {
    FilesetLocationInUseException refusal = new FilesetLocationInUseException(conflicts);
    WebTarget target;
    switch (drop) {
      case FILESET:
        doThrow(refusal).when(filesets).dropFileset(any());
        target = target("/metalakes/m/catalogs/c/schemas/s/filesets/dropped");
        break;
      case SCHEMA:
        doThrow(refusal).when(schemas).dropSchema(any(), anyBoolean());
        target = target("/metalakes/m/catalogs/c/schemas/s").queryParam("cascade", true);
        break;
      default:
        doThrow(refusal).when(catalogs).dropCatalog(any(), anyBoolean());
        target = target("/metalakes/m/catalogs/c").queryParam("force", true);
    }

    Response response =
        target
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .delete();
    Assertions.assertEquals(Response.Status.CONFLICT.getStatusCode(), response.getStatus());
    // The whole body, which includes the stack trace.
    response.bufferEntity();
    ErrorResponse error = response.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.IN_USE_CODE, error.getCode());
    Assertions.assertEquals(InUseException.class.getSimpleName(), error.getType());
    Assertions.assertNotNull(error.getStack());
    return response.readEntity(String.class);
  }

  private static void grantLoad(String catalog, String schema, String fileset) {
    GRANTS.add(catalog + ":USE_CATALOG");
    GRANTS.add(catalog + "." + schema + ":USE_SCHEMA");
    GRANTS.add(catalog + "." + schema + "." + fileset + ":READ_FILESET");
  }

  private static NameIdentifier fileset(String catalog, String schema, String name) {
    return NameIdentifier.of("m", catalog, schema, name);
  }
}

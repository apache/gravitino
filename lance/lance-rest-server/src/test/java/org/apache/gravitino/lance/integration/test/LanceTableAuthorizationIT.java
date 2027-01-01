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
package org.apache.gravitino.lance.integration.test;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.CatalogChange;
import org.apache.gravitino.Configs;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.integration.test.util.BaseIT;
import org.apache.gravitino.lance.common.utils.ArrowUtils;
import org.apache.gravitino.lance.common.utils.LanceConstants;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.server.web.ObjectMapperProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.lance.Dataset;
import org.lance.namespace.model.AlterTableDropColumnsRequest;
import org.lance.namespace.model.CreateNamespaceRequest;
import org.lance.namespace.model.DeclareTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.ListTablesResponse;
import org.lance.namespace.model.RegisterTableRequest;

/** Verifies that Lance REST table operations are authorized and filtered. */
public class LanceTableAuthorizationIT extends BaseIT {

  private static final String ADMIN = "lance_table_authz_admin";
  private static final String READER = "lance_table_authz_reader";
  private static final String PROBER = "lance_table_authz_prober";
  private static final String MUTATOR = "lance_table_authz_mutator";
  private static final String SCHEMA_OWNER = "lance_table_authz_schema_owner";
  private static final String LONE_OWNER = "lance_table_authz_lone_owner";
  private static final String CATALOG = "lance_table_authz_catalog";
  private static final String SCHEMA = "lance_table_authz_schema";
  // Tables created by the write tests live in their own schema, so the listing tests keep asserting
  // the exact contents of the read schema whatever order the tests run in.
  private static final String WRITE_SCHEMA = "lance_table_authz_write_schema";
  // Two schemas owned by users who created nothing in them, to exercise ancestor ownership.
  private static final String OWNED_SCHEMA = "lance_table_authz_owned_schema";
  private static final String LONE_SCHEMA = "lance_table_authz_lone_schema";

  // The hidden table sorts first so that a listing filtered after pagination rather than before it
  // would return an empty first page instead of the visible table.
  private static final String HIDDEN_TABLE = "a_hidden_table";
  private static final String VISIBLE_TABLE = "b_visible_table";
  private static final String MISSING_TABLE = "c_missing_table";
  private static final String PROBER_TABLE = "d_prober_table";
  private static final String MUTABLE_TABLE = "e_mutable_table";
  private static final String DEREGISTER_TABLE = "f_deregister_table";
  private static final String DROP_TABLE = "g_drop_table";
  private static final String OWNED_SCHEMA_TABLE = "h_owned_schema_table";
  private static final String LONE_SCHEMA_TABLE = "i_lone_schema_table";
  private static final String NON_LANCE_TABLE = "j_non_lance_table";
  private static final String EXIST_OK_TABLE = "k_exist_ok_table";
  private static final String EXIST_OK_NEW_TABLE = "l_exist_ok_new_table";
  private static final String CREATE_OVERWRITE_TABLE = "m_create_overwrite_table";
  private static final String DELIMITER = ".";

  @TempDir private static Path tempDir;

  private final HttpClient httpClient = HttpClient.newHttpClient();

  @BeforeAll
  public void startIntegrationTest() throws Exception {
    ignoreLanceAuxRestService = false;
    customConfigs.put(Configs.ENABLE_AUTHORIZATION.getKey(), "true");
    customConfigs.put(Configs.SERVICE_ADMINS.getKey(), ADMIN);
    customConfigs.put(Configs.AUTHENTICATORS.getKey(), "simple");
    customConfigs.put("SimpleAuthUserName", ADMIN);
    super.startIntegrationTest();

    String metalakeName = getLanceRESTServerMetalakeName();
    client.createMetalake(metalakeName, "Lance table authorization tests", null);
    GravitinoMetalake metalake = client.loadMetalake(metalakeName);
    metalake.addUser(READER);
    metalake.addUser(PROBER);
    metalake.addUser(MUTATOR);
    metalake.addUser(SCHEMA_OWNER);
    metalake.addUser(LONE_OWNER);

    createNamespace(CATALOG);
    createNamespace(id(CATALOG, SCHEMA));
    createNamespace(id(CATALOG, WRITE_SCHEMA));
    createNamespace(id(CATALOG, OWNED_SCHEMA));
    createNamespace(id(CATALOG, LONE_SCHEMA));
    registerTable(VISIBLE_TABLE);
    registerTable(HIDDEN_TABLE);
    createTable(WRITE_SCHEMA, MUTABLE_TABLE);
    assertStatus(
        200,
        createTable(
            ADMIN,
            WRITE_SCHEMA,
            EXIST_OK_TABLE,
            null,
            location(EXIST_OK_TABLE),
            Map.of("lance.storage.aws_secret_access_key", "table-value")));
    createTable(WRITE_SCHEMA, CREATE_OVERWRITE_TABLE);
    Catalog catalog = metalake.loadCatalog(CATALOG);
    catalog
        .asTableCatalog()
        .createTable(
            NameIdentifier.of(WRITE_SCHEMA, NON_LANCE_TABLE),
            new Column[] {Column.of("id", Types.IntegerType.get(), "id")},
            null,
            Map.of(
                Table.PROPERTY_TABLE_FORMAT,
                "delta",
                Table.PROPERTY_LOCATION,
                location(NON_LANCE_TABLE),
                Table.PROPERTY_EXTERNAL,
                "true"));
    // Registered by the admin, so neither owner below owns the table itself.
    assertStatus(200, registerExistingTable(ADMIN, OWNED_SCHEMA, OWNED_SCHEMA_TABLE));
    assertStatus(200, registerExistingTable(ADMIN, LONE_SCHEMA, LONE_SCHEMA_TABLE));
    setSchemaOwner(metalake, OWNED_SCHEMA, SCHEMA_OWNER);
    setSchemaOwner(metalake, LONE_SCHEMA, LONE_OWNER);

    SecurableObject catalogScope = SecurableObjects.ofCatalog(CATALOG, new ArrayList<>());
    SecurableObject schemaScope =
        SecurableObjects.ofSchema(catalogScope, SCHEMA, new ArrayList<>());
    SecurableObject writeSchemaScope =
        SecurableObjects.ofSchema(catalogScope, WRITE_SCHEMA, new ArrayList<>());

    // The reader may select exactly one table, so the other one must stay invisible even though
    // the reader can reach the schema holding it.
    grant(
        metalake,
        "lance_table_authz_reader_role",
        READER,
        List.of(
            SecurableObjects.ofCatalog(
                CATALOG, new ArrayList<>(List.of(Privileges.UseCatalog.allow()))),
            SecurableObjects.ofSchema(
                catalogScope, SCHEMA, new ArrayList<>(List.of(Privileges.UseSchema.allow()))),
            SecurableObjects.ofTable(
                schemaScope,
                VISIBLE_TABLE,
                new ArrayList<>(List.of(Privileges.SelectTable.allow()))),
            // Read access to the mutable table as well, so that denying a column change to the
            // reader can only be explained by the missing MODIFY_TABLE and not by the reader
            // being unable to reach the table at all.
            SecurableObjects.ofSchema(
                catalogScope, WRITE_SCHEMA, new ArrayList<>(List.of(Privileges.UseSchema.allow()))),
            SecurableObjects.ofTable(
                writeSchemaScope,
                MUTABLE_TABLE,
                new ArrayList<>(List.of(Privileges.SelectTable.allow()))),
            SecurableObjects.ofTable(
                writeSchemaScope,
                CREATE_OVERWRITE_TABLE,
                new ArrayList<>(List.of(Privileges.SelectTable.allow())))));

    grant(
        metalake,
        "lance_table_authz_prober_role",
        PROBER,
        List.of(
            SecurableObjects.ofCatalog(
                CATALOG, new ArrayList<>(List.of(Privileges.UseCatalog.allow()))),
            SecurableObjects.ofSchema(
                catalogScope,
                SCHEMA,
                new ArrayList<>(
                    List.of(Privileges.UseSchema.allow(), Privileges.CreateTable.allow()))),
            SecurableObjects.ofSchema(
                catalogScope,
                WRITE_SCHEMA,
                new ArrayList<>(
                    List.of(Privileges.UseSchema.allow(), Privileges.CreateTable.allow())))));

    // The schema owner holds USE_CATALOG and nothing else: everything below the catalog has to
    // come from owning the schema. The lone owner holds no role at all, so it owns a schema it
    // cannot reach.
    grant(
        metalake,
        "lance_table_authz_schema_owner_role",
        SCHEMA_OWNER,
        List.of(
            SecurableObjects.ofCatalog(
                CATALOG, new ArrayList<>(List.of(Privileges.UseCatalog.allow())))));

    // The mutator may change tables it does not own, which must not let it remove them.
    grant(
        metalake,
        "lance_table_authz_mutator_role",
        MUTATOR,
        List.of(
            SecurableObjects.ofCatalog(
                CATALOG, new ArrayList<>(List.of(Privileges.UseCatalog.allow()))),
            SecurableObjects.ofSchema(
                catalogScope,
                SCHEMA,
                new ArrayList<>(
                    List.of(Privileges.UseSchema.allow(), Privileges.ModifyTable.allow()))),
            SecurableObjects.ofSchema(
                catalogScope,
                WRITE_SCHEMA,
                new ArrayList<>(
                    List.of(Privileges.UseSchema.allow(), Privileges.ModifyTable.allow())))));
  }

  @AfterAll
  public void clean() throws Exception {
    try {
      if (client != null) {
        client.dropMetalake(getLanceRESTServerMetalakeName(), true);
      }
    } finally {
      super.stopIntegrationTest();
    }
  }

  @Test
  public void testTableReadRequiresTablePrivileges() throws Exception {
    assertStatus(200, table(READER, VISIBLE_TABLE, "describe"));
    assertStatus(200, table(READER, VISIBLE_TABLE, "exists"));

    HttpResponse<String> denied = table(READER, HIDDEN_TABLE, "describe");
    assertStatus(403, denied);
    // A denied describe must not leak the table location or any other stored property.
    Assertions.assertFalse(denied.body().contains(location(HIDDEN_TABLE)), denied.body());
    assertStatus(403, table(READER, HIDDEN_TABLE, "exists"));

    assertStatus(200, table(ADMIN, HIDDEN_TABLE, "describe"));
  }

  /** Verifies authorization rejects an inaccessible non-Lance table before format validation. */
  @Test
  public void testAuthorizationRunsBeforeFormatValidation() throws Exception {
    HttpResponse<String> denied = table(READER, WRITE_SCHEMA, NON_LANCE_TABLE, "describe");
    assertStatus(403, denied);
    Assertions.assertFalse(denied.body().contains(location(NON_LANCE_TABLE)), denied.body());

    assertStatus(400, table(ADMIN, WRITE_SCHEMA, NON_LANCE_TABLE, "describe"));
  }

  @Test
  public void testCreateTablePrivilegeProbesButDoesNotRead() throws Exception {
    // Clients probe before creating, so CREATE_TABLE authorizes the probe but not a read.
    assertStatus(200, table(PROBER, VISIBLE_TABLE, "exists"));
    assertStatus(403, table(PROBER, VISIBLE_TABLE, "describe"));
  }

  @Test
  public void testInaccessibleAndMissingTablesAreIndistinguishable() throws Exception {
    // Both are forbidden for the reader, so the endpoint cannot be used to probe for existence.
    assertStatus(403, table(READER, HIDDEN_TABLE, "describe"));
    assertStatus(403, table(READER, MISSING_TABLE, "describe"));

    // The privileged caller does see the difference.
    assertStatus(200, table(ADMIN, HIDDEN_TABLE, "describe"));
    assertStatus(404, table(ADMIN, MISSING_TABLE, "describe"));
  }

  @Test
  public void testTablesAreFilteredBeforePagination() throws Exception {
    Assertions.assertEquals(List.of(VISIBLE_TABLE), listTables(READER, 1));
    Assertions.assertEquals(List.of(VISIBLE_TABLE), listTables(READER, 10));
    Assertions.assertEquals(List.of(HIDDEN_TABLE, VISIBLE_TABLE), listTables(ADMIN, 10));
  }

  @Test
  public void testTableCreationRequiresCreateTablePrivilege() throws Exception {
    // Selecting a table is not creating one.
    assertStatus(403, register(READER, SCHEMA, "reader_table", null, location("reader_table")));
    assertStatus(403, declare(READER, SCHEMA, "reader_table"));

    assertStatus(200, registerExistingTable(PROBER, WRITE_SCHEMA, PROBER_TABLE));
    // Creating assigns ownership, so the creator can read back what it created even though it
    // holds no SELECT_TABLE privilege.
    assertStatus(200, table(PROBER, WRITE_SCHEMA, PROBER_TABLE, "describe"));
  }

  @Test
  public void testCreateTablePrivilegeCannotOverwriteAnotherOwnersTable() throws Exception {
    String replacement = location(HIDDEN_TABLE) + "overwritten/";
    assertStatus(403, register(PROBER, SCHEMA, HIDDEN_TABLE, "overwrite", replacement));

    // A denied overwrite must not have reached the metadata store.
    Assertions.assertEquals(location(HIDDEN_TABLE), describedLocation(ADMIN, HIDDEN_TABLE));
  }

  @Test
  void testRegistrationOverwriteKeepsOwnerAndReaderGrant() throws Exception {
    assertStatus(403, table(MUTATOR, SCHEMA, VISIBLE_TABLE, "deregister"));
    assertStatus(
        200, register(MUTATOR, SCHEMA, VISIBLE_TABLE, "overwrite", location(VISIBLE_TABLE)));

    Owner owner =
        client
            .loadMetalake(getLanceRESTServerMetalakeName())
            .getOwner(
                MetadataObjects.of(
                    List.of(CATALOG, SCHEMA, VISIBLE_TABLE), MetadataObject.Type.TABLE))
            .orElseThrow();
    Assertions.assertEquals(ADMIN, owner.name());
    assertStatus(200, table(READER, SCHEMA, VISIBLE_TABLE, "describe"));
    assertStatus(403, table(MUTATOR, SCHEMA, VISIBLE_TABLE, "deregister"));
    Assertions.assertTrue(Files.exists(Path.of(location(VISIBLE_TABLE))));
  }

  @Test
  void testCreateOverwriteKeepsOwnerAndReaderGrant() throws Exception {
    String originalLocation = location(CREATE_OVERWRITE_TABLE);
    String replacementLocation = tempDir.resolve(CREATE_OVERWRITE_TABLE + "_overwritten") + "/";
    assertStatus(403, table(MUTATOR, WRITE_SCHEMA, CREATE_OVERWRITE_TABLE, "deregister"));
    assertStatus(403, table(MUTATOR, WRITE_SCHEMA, CREATE_OVERWRITE_TABLE, "drop"));
    assertStatus(
        200,
        createTable(
            MUTATOR, WRITE_SCHEMA, CREATE_OVERWRITE_TABLE, "overwrite", replacementLocation));

    Owner owner =
        client
            .loadMetalake(getLanceRESTServerMetalakeName())
            .getOwner(
                MetadataObjects.of(
                    List.of(CATALOG, WRITE_SCHEMA, CREATE_OVERWRITE_TABLE),
                    MetadataObject.Type.TABLE))
            .orElseThrow();
    Assertions.assertEquals(ADMIN, owner.name());
    Assertions.assertEquals(
        replacementLocation, describe(READER, WRITE_SCHEMA, CREATE_OVERWRITE_TABLE).getLocation());
    assertStatus(403, table(MUTATOR, WRITE_SCHEMA, CREATE_OVERWRITE_TABLE, "deregister"));
    assertStatus(403, table(MUTATOR, WRITE_SCHEMA, CREATE_OVERWRITE_TABLE, "drop"));
    Assertions.assertTrue(Files.exists(Path.of(originalLocation)));
    Assertions.assertTrue(Files.exists(Path.of(replacementLocation)));
  }

  @Test
  public void testExistOkCreateKeepsTheExistingOwner() throws Exception {
    // The prober may create tables in the write schema but cannot read or remove this one.
    assertStatus(403, table(PROBER, WRITE_SCHEMA, EXIST_OK_TABLE, "describe"));

    GravitinoMetalake metalake = client.loadMetalake(getLanceRESTServerMetalakeName());
    SecurableObject catalogScope = SecurableObjects.ofCatalog(CATALOG, new ArrayList<>());
    SecurableObject schemaScope =
        SecurableObjects.ofSchema(catalogScope, WRITE_SCHEMA, new ArrayList<>());
    grant(
        metalake,
        "exist_ok_secrets",
        PROBER,
        List.of(
            SecurableObjects.ofTable(
                schemaScope,
                EXIST_OK_TABLE,
                new ArrayList<>(
                    List.of(
                        Privileges.UseSecrets.allow(),
                        Privileges.IncludeCredentialSecrets.allow())))));

    // The response still carries the existing table's metadata; authorizing that is #12955.
    assertExistOkStorageCredential("******");

    // exist_ok returned the existing table without creating it, so its owner is unchanged and the
    // prober still cannot read or remove it.
    Owner owner =
        client
            .loadMetalake(getLanceRESTServerMetalakeName())
            .getOwner(
                MetadataObjects.of(
                    List.of(CATALOG, WRITE_SCHEMA, EXIST_OK_TABLE), MetadataObject.Type.TABLE))
            .orElseThrow();
    Assertions.assertEquals(ADMIN, owner.name());
    assertStatus(403, table(PROBER, WRITE_SCHEMA, EXIST_OK_TABLE, "describe"));
    assertStatus(403, table(PROBER, WRITE_SCHEMA, EXIST_OK_TABLE, "drop"));
    Assertions.assertTrue(new File(location(EXIST_OK_TABLE)).exists());

    grant(
        metalake,
        "exist_ok_read",
        PROBER,
        List.of(
            SecurableObjects.ofTable(
                schemaScope,
                EXIST_OK_TABLE,
                new ArrayList<>(List.of(Privileges.SelectTable.allow())))));
    try {
      assertExistOkStorageCredential("table-value");
    } finally {
      metalake.deleteRole("exist_ok_read");
      metalake.deleteRole("exist_ok_secrets");
    }
  }

  private void assertExistOkStorageCredential(String expected) throws Exception {
    HttpResponse<String> response = createTable(PROBER, WRITE_SCHEMA, EXIST_OK_TABLE, "exist_ok");
    assertStatus(200, response);
    Assertions.assertEquals(
        expected,
        ObjectMapperProvider.objectMapper()
            .readTree(response.body())
            .path("storage_options")
            .path("aws_secret_access_key")
            .asText());
  }

  @Test
  public void testExistOkCreateOfMissingTableMakesTheCallerTheOwner() throws Exception {
    assertStatus(200, createTable(PROBER, WRITE_SCHEMA, EXIST_OK_NEW_TABLE, "exist_ok"));

    Owner owner =
        client
            .loadMetalake(getLanceRESTServerMetalakeName())
            .getOwner(
                MetadataObjects.of(
                    List.of(CATALOG, WRITE_SCHEMA, EXIST_OK_NEW_TABLE), MetadataObject.Type.TABLE))
            .orElseThrow();
    Assertions.assertEquals(PROBER, owner.name());
    assertStatus(200, table(PROBER, WRITE_SCHEMA, EXIST_OK_NEW_TABLE, "describe"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testNativeOverwriteRequiresModify(boolean register) throws Exception {
    String name = register ? "native_register_overwrite" : "native_create_overwrite";
    createTable(WRITE_SCHEMA, name);
    String replacement = location(name + "_replacement");
    try (GravitinoAdminClient prober =
        GravitinoAdminClient.builder(serverUri).withSimpleAuth(PROBER).build()) {
      Catalog catalog = prober.loadMetalake(getLanceRESTServerMetalakeName()).loadCatalog(CATALOG);
      Map<String, String> properties =
          Map.of(
              Table.PROPERTY_TABLE_FORMAT, "lance",
              Table.PROPERTY_LOCATION, replacement,
              Table.PROPERTY_EXTERNAL, "true",
              LanceConstants.LANCE_TABLE_REGISTER, Boolean.toString(register),
              LanceConstants.LANCE_CREATION_MODE, "OVERWRITE");
      Assertions.assertThrows(
          ForbiddenException.class,
          () ->
              catalog
                  .asTableCatalog()
                  .createTable(
                      NameIdentifier.of(WRITE_SCHEMA, name),
                      new Column[] {Column.of("replacement", Types.IntegerType.get())},
                      null,
                      properties));
    }
    Assertions.assertEquals(location(name), describe(ADMIN, WRITE_SCHEMA, name).getLocation());
    Assertions.assertEquals(List.of("id", "value"), describedColumns(name));
    try (Dataset original = Dataset.open().uri(location(name)).build()) {
      Assertions.assertEquals(
          List.of("id", "value"),
          original.getSchema().getFields().stream().map(Field::getName).toList());
    }
    Assertions.assertFalse(Files.exists(Path.of(replacement)));
  }

  @Test
  public void testNativeExistOkKeepsExistingOwnerAndInitializesNewTable() throws Exception {
    try (GravitinoAdminClient prober =
        GravitinoAdminClient.builder(serverUri).withSimpleAuth(PROBER).build()) {
      GravitinoMetalake metalake = prober.loadMetalake(getLanceRESTServerMetalakeName());
      Catalog catalog = metalake.loadCatalog(CATALOG);
      Map<String, String> properties =
          Map.of(
              Table.PROPERTY_TABLE_FORMAT, "lance",
              Table.PROPERTY_LOCATION, location("native_exist_ok"),
              LanceConstants.LANCE_CREATION_MODE, "EXIST_OK",
              LanceConstants.LANCE_TABLE_DECLARED, "true");
      Table existing =
          catalog
              .asTableCatalog()
              .createTable(
                  NameIdentifier.of(WRITE_SCHEMA, EXIST_OK_TABLE), new Column[0], null, properties);
      Assertions.assertEquals(
          location(EXIST_OK_TABLE), existing.properties().get(Table.PROPERTY_LOCATION));
      MetadataObject existingObject =
          MetadataObjects.of(
              List.of(CATALOG, WRITE_SCHEMA, EXIST_OK_TABLE), MetadataObject.Type.TABLE);
      Assertions.assertEquals(
          ADMIN,
          client
              .loadMetalake(getLanceRESTServerMetalakeName())
              .getOwner(existingObject)
              .orElseThrow()
              .name());
      assertStatus(403, table(PROBER, WRITE_SCHEMA, EXIST_OK_TABLE, "drop"));

      String newTable = "native_exist_ok_new";
      catalog
          .asTableCatalog()
          .createTable(NameIdentifier.of(WRITE_SCHEMA, newTable), new Column[0], null, properties);
      MetadataObject newObject =
          MetadataObjects.of(List.of(CATALOG, WRITE_SCHEMA, newTable), MetadataObject.Type.TABLE);
      Assertions.assertEquals(PROBER, metalake.getOwner(newObject).orElseThrow().name());
      // The same owner can repeat the request too; EXIST_OK does not become an ownership check.
      catalog
          .asTableCatalog()
          .createTable(NameIdentifier.of(WRITE_SCHEMA, newTable), new Column[0], null, properties);
      Assertions.assertEquals(PROBER, metalake.getOwner(newObject).orElseThrow().name());
    }
  }

  @Test
  public void testColumnMutationRequiresModifyTable() throws Exception {
    // The reader holds USE_CATALOG, USE_SCHEMA and SELECT_TABLE on this exact table, so it can
    // read the table. Asserting that first is what makes the denials below evidence that
    // SELECT_TABLE does not authorize a column change, rather than evidence that the reader
    // cannot reach the table.
    assertStatus(200, table(READER, WRITE_SCHEMA, MUTABLE_TABLE, "describe"));
    assertStatus(403, dropColumns(READER, MUTABLE_TABLE, "value"));
    assertStatus(403, alterColumns(READER, MUTABLE_TABLE, "value", "renamed"));
    Assertions.assertEquals(List.of("id", "value"), describedColumns(MUTABLE_TABLE));

    // An inherited MODIFY_TABLE grant authorizes both mutations, and each reaches the metadata
    // store rather than merely passing the authorization interceptor.
    assertStatus(200, alterColumns(MUTATOR, MUTABLE_TABLE, "value", "renamed"));
    Assertions.assertEquals(List.of("id", "renamed"), describedColumns(MUTABLE_TABLE));
    assertStatus(200, dropColumns(MUTATOR, MUTABLE_TABLE, "renamed"));
    Assertions.assertEquals(List.of("id"), describedColumns(MUTABLE_TABLE));

    assertStatus(404, dropColumns(MUTATOR, MISSING_TABLE, "value"));
  }

  @Test
  public void testRemovingATableRequiresOwnership() throws Exception {
    // MODIFY_TABLE alters a table but never removes it.
    assertStatus(403, table(MUTATOR, VISIBLE_TABLE, "deregister"));
    assertStatus(403, table(MUTATOR, VISIBLE_TABLE, "drop"));
    // The denied requests left the table in place.
    assertStatus(200, table(ADMIN, VISIBLE_TABLE, "describe"));

    // Ownership permits deregistration. Physical deletion also requires catalog permission.
    assertStatus(200, registerExistingTable(PROBER, WRITE_SCHEMA, DEREGISTER_TABLE));
    assertStatus(200, registerExistingTable(PROBER, WRITE_SCHEMA, DROP_TABLE));
    assertStatus(200, table(PROBER, WRITE_SCHEMA, DEREGISTER_TABLE, "deregister"));
    assertStatus(406, table(PROBER, WRITE_SCHEMA, DROP_TABLE, "drop"));
    assertStatus(200, table(PROBER, WRITE_SCHEMA, DROP_TABLE, "describe"));
    Assertions.assertTrue(Files.exists(Path.of(location(DROP_TABLE))));
    GravitinoMetalake metalake = client.loadMetalake(getLanceRESTServerMetalakeName());
    metalake.alterCatalog(
        CATALOG,
        CatalogChange.setProperty(LanceConstants.LANCE_ALLOW_EXTERNAL_TABLE_PURGE, "true"));
    try {
      assertStatus(200, table(PROBER, WRITE_SCHEMA, DROP_TABLE, "drop"));
      Assertions.assertFalse(Files.exists(Path.of(location(DROP_TABLE))));
    } finally {
      metalake.alterCatalog(
          CATALOG,
          CatalogChange.setProperty(LanceConstants.LANCE_ALLOW_EXTERNAL_TABLE_PURGE, "false"));
    }
    assertStatus(404, table(ADMIN, WRITE_SCHEMA, DEREGISTER_TABLE, "describe"));
    assertStatus(404, table(ADMIN, WRITE_SCHEMA, DROP_TABLE, "describe"));
  }

  @Test
  public void testSchemaOwnershipRemovesTablesTheOwnerDidNotCreate() throws Exception {
    // SCHEMA_OWNER_WITH_USE_CATALOG: the admin registered this table, so the only thing the caller
    // has is ownership of the schema holding it, plus USE_CATALOG.
    assertStatus(406, table(SCHEMA_OWNER, OWNED_SCHEMA, OWNED_SCHEMA_TABLE, "drop"));
    assertStatus(200, table(ADMIN, OWNED_SCHEMA, OWNED_SCHEMA_TABLE, "describe"));
    assertStatus(200, table(SCHEMA_OWNER, OWNED_SCHEMA, OWNED_SCHEMA_TABLE, "deregister"));
    assertStatus(404, table(ADMIN, OWNED_SCHEMA, OWNED_SCHEMA_TABLE, "describe"));
    Assertions.assertTrue(Files.exists(Path.of(location(OWNED_SCHEMA_TABLE))));
  }

  @Test
  public void testSchemaOwnershipWithoutUseCatalogRemovesNothing() throws Exception {
    // Ownership of the schema alone is not enough, the expression also requires USE_CATALOG.
    assertStatus(403, table(LONE_OWNER, LONE_SCHEMA, LONE_SCHEMA_TABLE, "drop"));
    assertStatus(403, table(LONE_OWNER, LONE_SCHEMA, LONE_SCHEMA_TABLE, "deregister"));
    assertStatus(403, dropColumns(LONE_OWNER, LONE_SCHEMA, LONE_SCHEMA_TABLE, "value"));
    assertStatus(200, table(ADMIN, LONE_SCHEMA, LONE_SCHEMA_TABLE, "describe"));
  }

  @Test
  public void testMutationConcealsTablesTheCallerMayNotSee() throws Exception {
    // Both are forbidden for the reader, so the endpoint cannot be used to probe for existence.
    HttpResponse<String> denied = table(READER, HIDDEN_TABLE, "deregister");
    assertStatus(403, denied);
    Assertions.assertFalse(denied.body().contains(location(HIDDEN_TABLE)), denied.body());
    assertStatus(403, table(READER, MISSING_TABLE, "deregister"));
    assertStatus(200, table(ADMIN, HIDDEN_TABLE, "describe"));
    assertStatus(404, table(ADMIN, MISSING_TABLE, "deregister"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"register", "create"})
  void testTableOwnerCannotPurgeAnotherSchemasData(String operation) throws Exception {
    String victim = "purge_victim_" + operation;
    String alias = "purge_alias_" + operation;
    Path parent = tempDir.resolve("purge_parent_" + operation);
    Path victimLocation = parent.resolve("victim");
    LanceDatasetTestUtils.createDataset(victimLocation.toString());
    assertStatus(200, register(ADMIN, SCHEMA, victim, null, victimLocation.toString()));
    try {
      assertStatus(403, table(PROBER, SCHEMA, victim, "describe"));
      if ("register".equals(operation)) {
        assertStatus(200, register(PROBER, WRITE_SCHEMA, alias, null, victimLocation.toString()));
      } else {
        Schema schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        HttpRequest create =
            request(PROBER, "/v1/table/" + id(CATALOG, WRITE_SCHEMA, alias) + "/create", "")
                .setHeader("Content-Type", "application/vnd.apache.arrow.stream")
                .setHeader(LanceConstants.LANCE_TABLE_LOCATION_HEADER, parent.toString())
                .POST(HttpRequest.BodyPublishers.ofByteArray(ArrowUtils.generateIpcStream(schema)))
                .build();
        assertStatus(200, httpClient.send(create, HttpResponse.BodyHandlers.ofString()));
      }
      HttpResponse<String> rejected = table(PROBER, WRITE_SCHEMA, alias, "drop");
      assertStatus(406, rejected);
      Assertions.assertTrue(
          rejected.body().contains(LanceConstants.LANCE_ALLOW_EXTERNAL_TABLE_PURGE));
      assertStatus(200, table(PROBER, WRITE_SCHEMA, alias, "describe"));
      assertStatus(200, table(ADMIN, SCHEMA, victim, "describe"));
      try (Dataset dataset = Dataset.open().uri(victimLocation.toString()).build()) {
        Assertions.assertFalse(dataset.getSchema().getFields().isEmpty());
      }
      assertStatus(200, table(PROBER, WRITE_SCHEMA, alias, "deregister"));
      Assertions.assertTrue(Files.exists(victimLocation));
    } finally {
      table(ADMIN, WRITE_SCHEMA, alias, "deregister");
      table(ADMIN, SCHEMA, victim, "deregister");
    }
  }

  private HttpResponse<String> dropColumns(String user, String tableName, String column)
      throws Exception {
    return dropColumns(user, WRITE_SCHEMA, tableName, column);
  }

  private HttpResponse<String> dropColumns(
      String user, String schema, String tableName, String column) throws Exception {
    AlterTableDropColumnsRequest body = new AlterTableDropColumnsRequest();
    body.setColumns(List.of(column));
    return send(user, "/v1/table/" + id(CATALOG, schema, tableName) + "/drop_columns", body);
  }

  private HttpResponse<String> alterColumns(
      String user, String tableName, String column, String renamedColumn) throws Exception {
    // Sent as raw JSON because the generated request model serializes the rename field in a shape
    // the server does not accept, which would fail with a 400 before authorization runs.
    // TODO: switch back to AlterTableAlterColumnsRequest once the lance-namespace models
    // serialize `rename` as a plain string, otherwise this test silently stops exercising the
    // request shape the models produce.
    return sendRaw(
        user,
        "/v1/table/" + id(CATALOG, WRITE_SCHEMA, tableName) + "/alter_columns",
        "{\"alterations\":[{\"path\":\"%s\",\"rename\":\"%s\"}]}".formatted(column, renamedColumn));
  }

  private List<String> listTables(String user, int limit) throws Exception {
    HttpRequest request =
        request(user, "/v1/namespace/" + id(CATALOG, SCHEMA) + "/table/list", "&limit=" + limit)
            .GET()
            .build();
    HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
    assertStatus(200, response);
    List<String> tables =
        new ArrayList<>(
            ObjectMapperProvider.objectMapper()
                .readValue(response.body(), ListTablesResponse.class)
                .getTables());
    tables.sort(String::compareTo);
    return tables;
  }

  private void setSchemaOwner(GravitinoMetalake metalake, String schemaName, String user) {
    MetadataObject schemaObject =
        MetadataObjects.of(List.of(CATALOG, schemaName), MetadataObject.Type.SCHEMA);
    metalake.setOwner(schemaObject, user, Owner.Type.USER);
  }

  private void grant(
      GravitinoMetalake metalake, String role, String user, List<SecurableObject> objects) {
    metalake.createRole(role, new HashMap<>(), objects);
    metalake.grantRolesToUser(List.of(role), user);
  }

  private String id(String... levels) {
    return String.join(DELIMITER, levels);
  }

  private String location(String tableName) {
    return tempDir.resolve(tableName).toString() + "/";
  }

  private void createNamespace(String namespaceId) throws Exception {
    CreateNamespaceRequest body = new CreateNamespaceRequest();
    for (String level : namespaceId.split("\\" + DELIMITER)) {
      body.addIdItem(level);
    }
    assertStatus(200, send(ADMIN, "/v1/namespace/" + namespaceId + "/create", body));
  }

  private void registerTable(String tableName) throws Exception {
    assertStatus(200, registerExistingTable(ADMIN, SCHEMA, tableName));
  }

  private void createTable(String schemaName, String tableName) throws Exception {
    assertStatus(200, createTable(ADMIN, schemaName, tableName, null));
  }

  private HttpResponse<String> createTable(
      String user, String schemaName, String tableName, String mode) throws Exception {
    return createTable(user, schemaName, tableName, mode, location(tableName));
  }

  private HttpResponse<String> createTable(
      String user, String schemaName, String tableName, String mode, String tableLocation)
      throws Exception {
    return createTable(user, schemaName, tableName, mode, tableLocation, Map.of());
  }

  private HttpResponse<String> createTable(
      String user,
      String schemaName,
      String tableName,
      String mode,
      String tableLocation,
      Map<String, String> properties)
      throws Exception {
    Schema schema =
        new Schema(
            List.of(
                Field.nullable("id", new ArrowType.Int(32, true)),
                Field.nullable("value", new ArrowType.Utf8())));
    HttpRequest request =
        request(
                user,
                "/v1/table/" + id(CATALOG, schemaName, tableName) + "/create",
                mode == null ? "" : "&mode=" + mode)
            .setHeader("Content-Type", "application/vnd.apache.arrow.stream")
            .setHeader(LanceConstants.LANCE_TABLE_LOCATION_HEADER, tableLocation)
            .setHeader(
                LanceConstants.LANCE_TABLE_PROPERTIES_PREFIX_HEADER,
                ObjectMapperProvider.objectMapper().writeValueAsString(properties))
            .POST(HttpRequest.BodyPublishers.ofByteArray(ArrowUtils.generateIpcStream(schema)))
            .build();
    return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
  }

  private HttpResponse<String> registerExistingTable(String user, String schema, String tableName)
      throws Exception {
    LanceDatasetTestUtils.createDataset(location(tableName));
    return register(user, schema, tableName, null, location(tableName));
  }

  private HttpResponse<String> register(
      String user, String schema, String tableName, String mode, String location) throws Exception {
    RegisterTableRequest body = new RegisterTableRequest();
    body.setId(List.of(CATALOG, schema, tableName));
    body.setLocation(location);
    body.setMode(mode);
    return send(user, "/v1/table/" + id(CATALOG, schema, tableName) + "/register", body);
  }

  private HttpResponse<String> declare(String user, String schema, String tableName)
      throws Exception {
    DeclareTableRequest body = new DeclareTableRequest();
    body.setId(List.of(CATALOG, schema, tableName));
    body.setLocation(location(tableName));
    return send(user, "/v1/table/" + id(CATALOG, schema, tableName) + "/declare", body);
  }

  private String describedLocation(String user, String tableName) throws Exception {
    return describe(user, tableName).getLocation();
  }

  private List<String> describedColumns(String tableName) throws Exception {
    return describe(ADMIN, WRITE_SCHEMA, tableName).getSchema().getFields().stream()
        .map(field -> field.getName())
        .toList();
  }

  private DescribeTableResponse describe(String user, String tableName) throws Exception {
    return describe(user, SCHEMA, tableName);
  }

  @Test
  public void testTableStorageOptionsEnforceSecretPrivileges() throws Exception {
    String metalakeName = getLanceRESTServerMetalakeName();
    GravitinoMetalake metalake = client.loadMetalake(metalakeName);
    String secretTable = "z_secret_options_table";
    String secretUser = "lance_table_secret_user";
    String baseRole = "lance_table_secret_base_role";
    String useSecretsRole = "lance_table_use_secrets_role";
    String includeCredsRole = "lance_table_include_creds_role";
    String staticKey = "lance.storage.aws_secret_access_key";
    String regionKey = "lance.storage.region";

    metalake.addUser(secretUser);
    try {
      Catalog catalog = metalake.loadCatalog(CATALOG);
      catalog
          .asTableCatalog()
          .createTable(
              NameIdentifier.of(WRITE_SCHEMA, secretTable),
              new Column[] {Column.of("id", Types.IntegerType.get(), "id")},
              null,
              Map.of(
                  Table.PROPERTY_TABLE_FORMAT,
                  "lance",
                  Table.PROPERTY_EXTERNAL,
                  "true",
                  LanceConstants.LANCE_LOCATION,
                  location(secretTable),
                  LanceConstants.LANCE_TABLE_DECLARED,
                  "true",
                  staticKey,
                  "tbl-secret-val",
                  regionKey,
                  "us-east-1"));

      SecurableObject catalogScope = SecurableObjects.ofCatalog(CATALOG, new ArrayList<>());
      SecurableObject writeSchemaScope =
          SecurableObjects.ofSchema(catalogScope, WRITE_SCHEMA, new ArrayList<>());
      grant(
          metalake,
          baseRole,
          secretUser,
          List.of(
              SecurableObjects.ofCatalog(
                  CATALOG, new ArrayList<>(List.of(Privileges.UseCatalog.allow()))),
              SecurableObjects.ofSchema(
                  catalogScope,
                  WRITE_SCHEMA,
                  new ArrayList<>(List.of(Privileges.UseSchema.allow()))),
              SecurableObjects.ofTable(
                  writeSchemaScope,
                  secretTable,
                  new ArrayList<>(List.of(Privileges.SelectTable.allow())))));

      // Without USE_SECRETS: storage_options keeps static credential masked.
      DescribeTableResponse withoutSecrets = describe(secretUser, WRITE_SCHEMA, secretTable);
      Assertions.assertEquals(
          "******", withoutSecrets.getStorageOptions().get("aws_secret_access_key"));
      Assertions.assertEquals("us-east-1", withoutSecrets.getStorageOptions().get("region"));
      Assertions.assertEquals("******", withoutSecrets.getProperties().get(staticKey));

      // With USE_SECRETS only: static storage credential still stays masked.
      grant(
          metalake,
          useSecretsRole,
          secretUser,
          List.of(
              SecurableObjects.ofTable(
                  writeSchemaScope,
                  secretTable,
                  new ArrayList<>(List.of(Privileges.UseSecrets.allow())))));
      DescribeTableResponse withUseSecrets = describe(secretUser, WRITE_SCHEMA, secretTable);
      Assertions.assertEquals(
          "******", withUseSecrets.getStorageOptions().get("aws_secret_access_key"));
      Assertions.assertEquals("us-east-1", withUseSecrets.getStorageOptions().get("region"));

      // With USE_SECRETS + INCLUDE_CREDENTIAL_SECRETS: storage_options resolves plaintext,
      // while properties stays masked.
      grant(
          metalake,
          includeCredsRole,
          secretUser,
          List.of(
              SecurableObjects.ofTable(
                  writeSchemaScope,
                  secretTable,
                  new ArrayList<>(List.of(Privileges.IncludeCredentialSecrets.allow())))));
      DescribeTableResponse withIncludeCreds = describe(secretUser, WRITE_SCHEMA, secretTable);
      Assertions.assertEquals(
          "tbl-secret-val", withIncludeCreds.getStorageOptions().get("aws_secret_access_key"));
      Assertions.assertEquals("us-east-1", withIncludeCreds.getStorageOptions().get("region"));
      Assertions.assertEquals("******", withIncludeCreds.getProperties().get(staticKey));
    } finally {
      metalake
          .loadCatalog(CATALOG)
          .asTableCatalog()
          .dropTable(NameIdentifier.of(WRITE_SCHEMA, secretTable));
      metalake.deleteRole(includeCredsRole);
      metalake.deleteRole(useSecretsRole);
      metalake.deleteRole(baseRole);
      metalake.removeUser(secretUser);
    }
  }

  private DescribeTableResponse describe(String user, String schemaName, String tableName)
      throws Exception {
    HttpResponse<String> response = table(user, schemaName, tableName, "describe");
    assertStatus(200, response);
    return ObjectMapperProvider.objectMapper()
        .readValue(response.body(), DescribeTableResponse.class);
  }

  private HttpResponse<String> table(String user, String tableName, String operation)
      throws Exception {
    return table(user, SCHEMA, tableName, operation);
  }

  private HttpResponse<String> table(String user, String schema, String tableName, String operation)
      throws Exception {
    HttpRequest request =
        request(user, "/v1/table/" + id(CATALOG, schema, tableName) + "/" + operation, "")
            .POST(HttpRequest.BodyPublishers.ofString("{}"))
            .build();
    return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
  }

  private HttpResponse<String> send(String user, String path, Object body) throws Exception {
    return sendRaw(user, path, ObjectMapperProvider.objectMapper().writeValueAsString(body));
  }

  private HttpResponse<String> sendRaw(String user, String path, String body) throws Exception {
    HttpRequest request =
        request(user, path, "").POST(HttpRequest.BodyPublishers.ofString(body)).build();
    return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
  }

  private HttpRequest.Builder request(String user, String path, String extraQuery) {
    String credentials =
        Base64.getEncoder().encodeToString((user + ":dummy").getBytes(StandardCharsets.UTF_8));
    return HttpRequest.newBuilder()
        .uri(
            URI.create(
                String.format(
                    "http://localhost:%d/lance%s?delimiter=%s%s",
                    getLanceRESTServerPort(), path, DELIMITER, extraQuery)))
        .header(
            AuthConstants.HTTP_HEADER_AUTHORIZATION,
            AuthConstants.AUTHORIZATION_BASIC_HEADER + credentials)
        .header(AuthConstants.X_GRAVITINO_ACTIVE_ROLES_HEADER, "ALL")
        .header("Content-Type", "application/json");
  }

  private void assertStatus(int expected, HttpResponse<String> response) {
    Assertions.assertEquals(expected, response.statusCode(), "Unexpected body: " + response.body());
  }
}

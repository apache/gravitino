/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.gravitino.iceberg.integration.test;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.ws.rs.client.Client;
import javax.ws.rs.client.ClientBuilder;
import javax.ws.rs.core.Response;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.integration.test.util.GravitinoITUtils;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.awaitility.Awaitility;
import org.glassfish.jersey.client.authentication.HttpAuthenticationFeature;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Verifies that async purge uses the current schema owner, including after table name reuse. */
@Tag("gravitino-docker-test")
public class IcebergAsyncPurgeAuthorizationIT extends IcebergAuthorizationIT {

  @TempDir private static Path warehouse;

  /** Isolates the files managed by the async cleanup worker from other authorization tests. */
  @Override
  protected Map<String, String> getCustomProperties() {
    return ImmutableMap.of(IcebergConstants.WAREHOUSE, warehouse.toUri().toString());
  }

  @ParameterizedTest(name = "recreate table = {0}")
  @ValueSource(booleans = {false, true})
  void testSchemaOwnerChange(boolean recreate) {
    String schemaName = GravitinoITUtils.genRandomName("purge");
    TableIdentifier table = TableIdentifier.of(schemaName, "test_table");
    MetadataObject schema =
        MetadataObjects.of(
            ImmutableList.of(GRAVITINO_CATALOG_NAME, schemaName), MetadataObject.Type.SCHEMA);
    createNestedNamespaceViaIRC(schemaName);
    revokeUserRoles();
    grantUsage(schemaName);
    createTableViaIRC(new String[] {schemaName}, table.name());
    metalakeClientWithAllPrivilege.setOwner(schema, NORMAL_USER, Owner.Type.USER);

    Client user =
        ClientBuilder.newClient().register(HttpAuthenticationFeature.basic(NORMAL_USER, "mock"));
    try {
      if (recreate) {
        assertAsyncPurge(user, table, 204);
        // The cleanup worker reserves the name until it has removed the old files.
        Awaitility.await()
            .atMost(60, TimeUnit.SECONDS)
            .pollInterval(500, TimeUnit.MILLISECONDS)
            .ignoreExceptionsInstanceOf(AlreadyExistsException.class)
            .untilAsserted(() -> createTableViaIRC(new String[] {schemaName}, table.name()));
      }

      UUID tableId = adminIcebergCatalog.loadTable(table).uuid();
      metalakeClientWithAllPrivilege.setOwner(schema, SUPER_USER, Owner.Type.USER);
      assertAsyncPurge(user, table, 403);
      Assertions.assertEquals(tableId, adminIcebergCatalog.loadTable(table).uuid());

      metalakeClientWithAllPrivilege.setOwner(schema, NORMAL_USER, Owner.Type.USER);
      assertAsyncPurge(user, table, 204);
      Assertions.assertFalse(adminIcebergCatalog.tableExists(table));
    } finally {
      user.close();
    }
  }

  private void grantUsage(String schemaName) {
    SecurableObject catalog =
        SecurableObjects.ofCatalog(
            GRAVITINO_CATALOG_NAME, ImmutableList.of(Privileges.UseCatalog.allow()));
    SecurableObject schema =
        SecurableObjects.ofSchema(
            catalog, schemaName, ImmutableList.of(Privileges.UseSchema.allow()));
    String role = "use_" + schemaName;
    metalakeClientWithAllPrivilege.createRole(
        role, ImmutableMap.of(), ImmutableList.of(catalog, schema));
    metalakeClientWithAllPrivilege.grantRolesToUser(ImmutableList.of(role), NORMAL_USER);
  }

  private void assertAsyncPurge(Client user, TableIdentifier table, int expectedStatus) {
    try (Response response =
        user.target(getIcebergRestServiceUri())
            .path("v1/namespaces")
            .path(table.namespace().toString())
            .path("tables")
            .path(table.name())
            .queryParam("purgeRequested", true)
            .request()
            .header(IcebergRequestContext.ASYNC_PURGE_HEADER, "true")
            .delete()) {
      Assertions.assertEquals(
          expectedStatus, response.getStatus(), () -> response.readEntity(String.class));
    }
  }
}

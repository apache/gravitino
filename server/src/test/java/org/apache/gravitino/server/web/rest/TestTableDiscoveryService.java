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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.CatalogDispatcher;
import org.apache.gravitino.catalog.SchemaDispatcher;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.discovery.TableAccessRequest;
import org.apache.gravitino.discovery.TableSummary;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Test;

public class TestTableDiscoveryService {

  @Test
  public void testBrowseVisibilityAndNoLeakageOfHiddenFields() {
    CatalogDispatcher catalogs = mock(CatalogDispatcher.class);
    SchemaDispatcher schemas = mock(SchemaDispatcher.class);
    TableDispatcher tables = mock(TableDispatcher.class);

    NameIdentifier catIdent = NameIdentifier.of("m1", "c1");
    Catalog catalog = mock(Catalog.class);
    when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(catalog.properties())
        .thenReturn(
            Map.of(
                Table.PROPERTY_ACCESS_REQUEST_URL_TEMPLATE,
                "https://approvals.example.com/req?table={table}&action={action}"));
    when(catalogs.listCatalogs(Namespace.of("m1"))).thenReturn(new NameIdentifier[] {catIdent});
    when(catalogs.loadCatalog(catIdent)).thenReturn(catalog);

    NameIdentifier schemaIdent = NameIdentifier.of("m1", "c1", "s1");
    when(schemas.listSchemas(Namespace.of("m1", "c1")))
        .thenReturn(new NameIdentifier[] {schemaIdent});

    NameIdentifier tBrowse = NameIdentifier.of("m1", "c1", "s1", "orders");
    NameIdentifier tHidden = NameIdentifier.of("m1", "c1", "s1", "secret_payroll");
    when(tables.listTables(Namespace.of("m1", "c1", "s1")))
        .thenReturn(new NameIdentifier[] {tBrowse, tHidden});

    Table ordersTable = mock(Table.class);
    when(ordersTable.comment()).thenReturn("raw_internal_comment_ssn");
    when(ordersTable.columns())
        .thenReturn(new Column[] {Column.of("secret_ssn_col", Types.StringType.get())});
    when(ordersTable.properties())
        .thenReturn(Map.of(Table.PROPERTY_APPROVED_DESCRIPTION, "Approved daily customer orders"));
    when(tables.loadTable(tBrowse)).thenReturn(ordersTable);

    Table hiddenTable = mock(Table.class);
    when(hiddenTable.properties())
        .thenReturn(Map.of(Table.PROPERTY_APPROVED_DESCRIPTION, "Payroll"));
    when(tables.loadTable(tHidden)).thenReturn(hiddenTable);

    // Discovery-only user: has BROWSE on "orders" only, no SELECT_TABLE, no access to
    // "secret_payroll"
    GravitinoAuthorizer browseOnlyAuth = mock(GravitinoAuthorizer.class);
    when(browseOnlyAuth.authorize(any(), any(), any(), any(), any()))
        .thenAnswer(
            inv -> {
              MetadataObject obj = inv.getArgument(2);
              Privilege.Name priv = inv.getArgument(3);
              return priv == Privilege.Name.BROWSE && "c1.s1.orders".equals(obj.fullName());
            });

    TableDiscoveryService service =
        new TableDiscoveryService(catalogs, schemas, tables, () -> browseOnlyAuth);

    // 1. Discovery-only user sees "orders" with approvedDescription
    List<TableSummary> all = service.searchTableSummaries("m1", null, null, null, 50);
    assertEquals(1, all.size());
    assertEquals(NameIdentifier.of("c1", "s1", "orders"), all.get(0).identifier());
    assertEquals("Approved daily customer orders", all.get(0).approvedDescription().orElse(null));

    // 2. Hidden columns ("secret_ssn_col") and raw comments ("raw_internal_comment_ssn") must NOT
    // match!
    assertTrue(service.searchTableSummaries("m1", "secret_ssn_col", null, null, 50).isEmpty());
    assertTrue(
        service.searchTableSummaries("m1", "raw_internal_comment_ssn", null, null, 50).isEmpty());

    // 3. Approved description matches
    assertEquals(1, service.searchTableSummaries("m1", "customer orders", null, null, 50).size());

    // 4. Revoking BROWSE removes the result
    GravitinoAuthorizer noAccessAuth = mock(GravitinoAuthorizer.class);
    when(noAccessAuth.authorize(any(), any(), any(), any(), any())).thenReturn(false);
    TableDiscoveryService revokedService =
        new TableDiscoveryService(catalogs, schemas, tables, () -> noAccessAuth);
    assertTrue(revokedService.searchTableSummaries("m1", null, null, null, 50).isEmpty());
  }

  @Test
  public void testAccessRequestRoutingAndHiddenTableProtection() {
    CatalogDispatcher catalogs = mock(CatalogDispatcher.class);
    SchemaDispatcher schemas = mock(SchemaDispatcher.class);
    TableDispatcher tables = mock(TableDispatcher.class);

    NameIdentifier catIdent = NameIdentifier.of("m1", "c1");
    Catalog catalog = mock(Catalog.class);
    when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(catalog.properties())
        .thenReturn(
            Map.of(
                Table.PROPERTY_ACCESS_REQUEST_URL_TEMPLATE,
                "https://approvals.example.com/req?table={table}&action={action}"));
    when(catalogs.loadCatalog(catIdent)).thenReturn(catalog);

    NameIdentifier tBrowse = NameIdentifier.of("m1", "c1", "s1", "orders");
    Table ordersTable = mock(Table.class);
    when(ordersTable.properties()).thenReturn(Map.of());
    when(tables.loadTable(tBrowse)).thenReturn(ordersTable);

    GravitinoAuthorizer browseOnlyAuth = mock(GravitinoAuthorizer.class);
    when(browseOnlyAuth.authorize(any(), any(), any(), any(), any()))
        .thenAnswer(
            inv -> {
              MetadataObject obj = inv.getArgument(2);
              Privilege.Name priv = inv.getArgument(3);
              return priv == Privilege.Name.BROWSE && "c1.s1.orders".equals(obj.fullName());
            });

    TableDiscoveryService service =
        new TableDiscoveryService(catalogs, schemas, tables, () -> browseOnlyAuth);

    TableAccessRequest req = service.routeAccessRequest("m1", "c1", "s1", "orders", "SELECT_TABLE");
    assertTrue(req.destinationConfigured());
    assertEquals(
        "https://approvals.example.com/req?table=c1.s1.orders&action=SELECT_TABLE",
        req.approvalUrl().orElse(null));
    assertEquals(List.of("USE_CATALOG", "USE_SCHEMA", "SELECT_TABLE"), req.missingPrivileges());

    // Hidden table must remain undiscoverable
    assertThrows(
        ForbiddenException.class,
        () -> service.routeAccessRequest("m1", "c1", "s1", "secret_payroll", "SELECT_TABLE"));

    // Missing destination is handled clearly
    when(catalog.properties()).thenReturn(Map.of());
    TableAccessRequest missingDest =
        service.routeAccessRequest("m1", "c1", "s1", "orders", "SELECT_TABLE");
    assertFalse(missingDest.destinationConfigured());
    assertTrue(missingDest.approvalUrl().isEmpty());
  }
}

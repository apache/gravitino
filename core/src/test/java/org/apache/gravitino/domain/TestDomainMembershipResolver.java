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
package org.apache.gravitino.domain;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsDomainOperations;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.CatalogTestUtils;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.meta.GenericEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.tag.TagAssignment;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

class TestDomainMembershipResolver {
  private static final String METALAKE = "metalake";
  private static final MetadataObject TABLE = object("cat.db.trades", MetadataObject.Type.TABLE);
  private static final MetadataObject SCHEMA = object("cat.db", MetadataObject.Type.SCHEMA);
  private static final MetadataObject CATALOG = object("cat", MetadataObject.Type.CATALOG);
  private static final AuditInfo AUDIT =
      AuditInfo.builder().withCreator("test").withCreateTime(Instant.EPOCH).build();

  private CatalogManager previousCatalogManager;
  private EntityStore store;
  private SupportsRelationOperations relations;
  private DomainMembershipResolver resolver;
  private SupportsDomainOperations domainOperations;
  private MockedStatic<MetadataObjectUtil> metadataObjects;
  private final Map<MetadataObject, Long> objectIds = new HashMap<>();
  private final Map<Long, MetadataObject> candidateObjects = new HashMap<>();
  private final Map<String, List<TagEntity>> assignments = new HashMap<>();
  private final Map<Long, List<GenericEntity>> candidates = new HashMap<>();
  private final Map<String, List<GenericEntity>> valuedCandidates = new HashMap<>();

  @BeforeEach
  void setUp() throws Exception {
    previousCatalogManager =
        (CatalogManager) FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
    CatalogManager catalogManager = mock(CatalogManager.class);
    BaseCatalog<?> catalog = mock(BaseCatalog.class);
    CatalogTestUtils.mockDoWithCatalog(catalogManager, catalog);
    when(catalog.capability()).thenReturn(Capability.DEFAULT);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    store = mock(EntityStore.class);
    relations = mock(SupportsRelationOperations.class);
    when(store.relationOperations()).thenReturn(relations);
    domainOperations = mock(SupportsDomainOperations.class);
    when(store.domainOperations()).thenReturn(domainOperations);
    when(domainOperations.listDirectTagsByObjectIds(eq(METALAKE), any(), anyList()))
        .thenAnswer(
            call -> {
              Map<Long, List<TagEntity>> result = new HashMap<>();
              for (long id : call.<List<Long>>getArgument(2)) {
                MetadataObject object = candidateObjects.get(id);
                assertEquals(object.type(), call.getArgument(1));
                List<TagEntity> tags =
                    assignments.get(MetadataObjectUtil.toEntityIdent(METALAKE, object).toString());
                if (tags != null) {
                  result.put(id, tags);
                }
              }
              return result;
            });
    resolver = new DomainMembershipResolver(store);
    metadataObjects = mockStatic(MetadataObjectUtil.class, CALLS_REAL_METHODS);
    metadataObjects
        .when(() -> MetadataObjectUtil.checkMetadataObject(anyString(), any()))
        .thenAnswer(call -> null);
    when(domainOperations.listDomainAssignments(eq(METALAKE), anyList(), any(), any()))
        .thenAnswer(
            call -> {
              Map<Long, List<GenericEntity>> result = new HashMap<>();
              for (DomainEntity domain : call.<List<DomainEntity>>getArgument(1)) {
                List<GenericEntity> rows =
                    valuedCandidates.getOrDefault(
                        domain.backingTagId() + "=" + domain.backingTagValue(),
                        candidates.getOrDefault(domain.backingTagId(), Collections.emptyList()));
                result.put(
                    domain.id(),
                    rows.stream()
                        .filter(
                            row ->
                                call.<Set<MetadataObject.Type>>getArgument(2)
                                    .contains(MetadataObject.Type.valueOf(row.type().name())))
                        .collect(Collectors.toList()));
              }
              return result;
            });
    when(relations.batchListEntitiesByRelation(
            eq(SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL), anyList(), any()))
        .thenAnswer(
            call -> {
              List<RelationalEntity<?>> result = new ArrayList<>();
              for (NameIdentifier ident : call.<List<NameIdentifier>>getArgument(1)) {
                for (TagEntity tag :
                    assignments.getOrDefault(ident.toString(), Collections.emptyList())) {
                  result.add(
                      new RelationalEntity<>(
                          SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                          ident,
                          call.getArgument(2),
                          tag));
                }
              }
              return result;
            });
    when(relations.listEntitiesByRelation(
            eq(SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL),
            any(NameIdentifier.class),
            any(Entity.EntityType.class)))
        .thenAnswer(
            call ->
                assignments.getOrDefault(
                    call.<NameIdentifier>getArgument(1).toString(), Collections.emptyList()));
  }

  @AfterEach
  void tearDown() throws IllegalAccessException {
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "catalogManager", previousCatalogManager, true);
    metadataObjects.close();
  }

  @Test
  void testDirectMembersListContainersOnceWithoutExpansion() throws Exception {
    DomainEntity finance = domain(1, "Finance", null, 10L, null);
    DomainEntity trading = domain(2, "Trading", "Finance", 20L, null);
    DomainEntity tax = domain(3, "Tax", "Finance", 30L, "tax");
    DomainEntity[] domains = {finance, trading, tax};
    MetadataObject view = object("cat.db.positions", MetadataObject.Type.VIEW);
    MetadataObject otherValue = object("cat.db.files", MetadataObject.Type.FILESET);
    // Finance tags the catalog and a leaf; Trading tags the schema and the same leaf.
    candidate(
        10,
        CATALOG,
        TABLE,
        object("cat.db.trades.column", MetadataObject.Type.COLUMN),
        object("cat.db.func", MetadataObject.Type.FUNCTION));
    candidate(20, SCHEMA, TABLE);
    // The valued binding of Tax matches only the assignments with its exact value.
    valuedCandidate(30, "tax", view);
    valuedCandidate(30, "other", otherValue);

    DomainMember[] members = resolver.listMembers(METALAKE, finance, domains, direct().build());
    assertArrayEquals(
        new MetadataObject[] {CATALOG, SCHEMA, TABLE, view},
        Arrays.stream(members).map(DomainMember::object).toArray(MetadataObject[]::new));
    assertArrayEquals(new DomainRelation[] {DomainRelation.direct()}, members[0].relations());
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.viaSubdomain("Trading")}, members[1].relations());
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.direct(), DomainRelation.viaSubdomain("Trading")},
        members[2].relations());
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.viaSubdomain("Tax")}, members[3].relations());

    // Neither catalog nor schema is expanded, and no effective tag is resolved.
    verify(store, never()).list(any(), any(), any());
    verify(store, never()).listDescendantSchemas(any());
    verify(relations, never())
        .listEntitiesByRelation(
            eq(SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL),
            any(NameIdentifier.class),
            any(Entity.EntityType.class));
    verify(domainOperations)
        .listDomainAssignments(
            eq(METALAKE),
            eq(Arrays.asList(finance, tax, trading)),
            any(),
            eq(Collections.emptyMap()));

    // A sub-domain lists its own assignments as direct.
    DomainMember[] tradingMembers =
        resolver.listMembers(METALAKE, trading, domains, direct().build());
    assertArrayEquals(
        new MetadataObject[] {SCHEMA, TABLE},
        Arrays.stream(tradingMembers).map(DomainMember::object).toArray(MetadataObject[]::new));
    for (DomainMember member : tradingMembers) {
      assertArrayEquals(new DomainRelation[] {DomainRelation.direct()}, member.relations());
    }
  }

  @Test
  void testDirectMemberFilters() {
    DomainEntity finance = domain(1, "Finance", null, 10L, null);
    DomainEntity trading = domain(2, "Trading", "Finance", 20L, null);
    DomainEntity[] domains = {finance, trading};
    candidate(10, CATALOG, TABLE);
    candidate(20, SCHEMA, TABLE);

    assertArrayEquals(
        new MetadataObject[] {CATALOG, SCHEMA},
        objects(
            resolver.listMembers(
                METALAKE,
                finance,
                domains,
                direct()
                    .withTypes(MetadataObject.Type.CATALOG, MetadataObject.Type.SCHEMA)
                    .build())));
    assertArrayEquals(
        new MetadataObject[] {TABLE},
        objects(
            resolver.listMembers(
                METALAKE,
                finance,
                domains,
                direct().withTypes(MetadataObject.Type.TABLE).build())));
    assertArrayEquals(
        new MetadataObject[] {SCHEMA, TABLE},
        objects(
            resolver.listMembers(
                METALAKE, finance, domains, direct().withNameContains("CAT.DB").build())));

    assign(SCHEMA, tag(20, "trading"));
    assign(TABLE, tag(10, "finance"), tag(20, "trading"));
    // Selecting a sub-domain selects its members but keeps all their relations.
    DomainMember[] selected =
        resolver.listMembers(METALAKE, finance, domains, direct().withDomains("Trading").build());
    assertArrayEquals(new MetadataObject[] {SCHEMA, TABLE}, objects(selected));
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.direct(), DomainRelation.viaSubdomain("Trading")},
        selected[1].relations());
    assertEquals(
        3,
        resolver.listMembers(METALAKE, finance, domains, direct().withDomains("Finance").build())
            .length);
    assertEquals(
        0,
        resolver.listMembers(METALAKE, finance, domains, direct().withDomains("missing").build())
            .length);
  }

  @Test
  void testFilteredListingKeepsAllPathsOnlyForSelectedObjects() throws Exception {
    DomainEntity parent = domain(1, "Finance", null, 10L, null);
    DomainEntity trading = domain(2, "Trading", "Finance", 20L, null);
    DomainEntity tax = domain(3, "Tax", "Finance", 30L, "tax");
    candidate(20, TABLE);
    valuedCandidate(30, "tax", TABLE, SCHEMA);
    assign(TABLE, tag(20, "trading"), tag(30, "dept", "tax"));
    DomainMember[] members =
        resolver.listMembers(
            METALAKE,
            parent,
            new DomainEntity[] {trading, tax},
            direct().withDomains("Trading").build());
    assertArrayEquals(new MetadataObject[] {TABLE}, objects(members));
    assertArrayEquals(
        new DomainRelation[] {
          DomainRelation.viaSubdomain("Tax"), DomainRelation.viaSubdomain("Trading")
        },
        members[0].relations());
    verify(domainOperations)
        .listDomainAssignments(
            eq(METALAKE), eq(List.of(trading)), any(), eq(Collections.emptyMap()));
    verify(domainOperations)
        .listDirectTagsByObjectIds(
            METALAKE, MetadataObject.Type.TABLE, List.of(objectIds.get(TABLE)));
  }

  @Test
  void testWideScopeUsesCandidateCountToChooseLookup() throws Exception {
    DomainEntity parent = domain(1, "Finance", null, 1L, null);
    DomainEntity[] children = new DomainEntity[1000];
    for (int i = 0; i < children.length; i++) {
      children[i] = domain(i + 2, "Child" + i, "Finance", (long) i + 2, null);
    }
    DomainMemberFilter filter = direct().withDomains("Child0").build();
    assertEquals(0, resolver.listMembers(METALAKE, parent, children, filter).length);
    candidate(2, CATALOG, SCHEMA);
    assign(CATALOG, tag(2, "selected"));
    assign(SCHEMA, tag(2, "selected"));
    assertArrayEquals(
        new MetadataObject[] {CATALOG, SCHEMA},
        objects(resolver.listMembers(METALAKE, parent, children, filter)));
    verify(domainOperations)
        .listDirectTagsByObjectIds(
            METALAKE, MetadataObject.Type.CATALOG, List.of(objectIds.get(CATALOG)));
    verify(domainOperations)
        .listDirectTagsByObjectIds(
            METALAKE, MetadataObject.Type.SCHEMA, List.of(objectIds.get(SCHEMA)));

    MetadataObject[] tables = new MetadataObject[1001];
    for (int i = 0; i < tables.length; i++) {
      tables[i] = object("cat.db.table" + i, MetadataObject.Type.TABLE);
    }
    candidate(2, tables);
    // The second query observes a rename of the same stable table ID.
    MetadataObject renamed = object("cat.db.renamed", MetadataObject.Type.TABLE);
    objectIds.put(renamed, objectIds.get(tables[0]));
    candidate(children[999].backingTagId(), renamed);
    DomainMember[] members = resolver.listMembers(METALAKE, parent, children, filter);
    assertEquals(tables.length, members.length);
    assertArrayEquals(
        new DomainRelation[] {
          DomainRelation.viaSubdomain("Child0"), DomainRelation.viaSubdomain("Child999")
        },
        members[0].relations());
    DomainMember[] filtered =
        resolver.listMembers(
            METALAKE, parent, children, direct().withNameContains("table0").build());
    assertArrayEquals(new MetadataObject[] {tables[0]}, objects(filtered));
    assertArrayEquals(members[0].relations(), filtered[0].relations());
    assertEquals(
        0,
        resolver.listMembers(
                METALAKE, parent, children, direct().withNameContains("renamed").build())
            .length);
    verify(domainOperations, times(3))
        .listDomainAssignments(
            eq(METALAKE), eq(List.of(children[0])), any(), eq(Collections.emptyMap()));
    verify(domainOperations)
        .listDomainAssignments(eq(METALAKE), anyList(), any(), eq(Map.of(2L, candidates.get(2L))));
  }

  @Test
  void testNameFilterAllowsJoinOnlyWhenEveryCandidateMatches() throws Exception {
    DomainEntity parent = domain(1, "Finance", null, 10L, null);
    DomainEntity child = domain(2, "Trading", "Finance", 20L, null);
    DomainEntity[] children = {child};
    MetadataObject[] tables = new MetadataObject[502];
    for (int i = 0; i < tables.length; i++) {
      String prefix = i == 501 ? "other" : "subset";
      tables[i] = object("cat.sales." + prefix + i, MetadataObject.Type.TABLE);
      assign(tables[i], tag(20, "trading"));
    }
    candidate(20, tables);
    candidate(10, tables[0]);
    assign(tables[0], tag(10, "finance"), tag(20, "trading"));
    DomainMember[] all =
        resolver.listMembers(
            METALAKE,
            parent,
            children,
            direct().withDomains("Trading").withNameContains("CAT.SALES").build());
    assertEquals(502, all.length);
    verify(domainOperations)
        .listDomainAssignments(
            eq(METALAKE), eq(List.of(parent)), any(), eq(Map.of(child.id(), candidates.get(20L))));
    verify(domainOperations, never()).listDirectTagsByObjectIds(anyString(), any(), anyList());

    DomainMember[] subset =
        resolver.listMembers(
            METALAKE,
            parent,
            children,
            direct().withDomains("Trading").withNameContains("subset").build());
    assertEquals(501, subset.length);
    verify(domainOperations)
        .listDirectTagsByObjectIds(
            eq(METALAKE), eq(MetadataObject.Type.TABLE), argThat(ids -> ids.size() == 501));
    assertEquals(tables[0], subset[0].object());
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.direct(), DomainRelation.viaSubdomain("Trading")},
        subset[0].relations());
    assertArrayEquals(subset[0].relations(), all[1].relations());
  }

  @Test
  void testDirectListingRelationsMatchOnlyAssignmentsWithoutValue() throws Exception {
    DomainEntity finance = domain(1, "Finance", null, 10L, null);
    DomainEntity trading = domain(2, "Trading", "Finance", 20L, null);
    DomainEntity risk = domain(3, "Risk", "Finance", 40L, null);
    DomainEntity[] children = {trading, risk};
    DomainMemberFilter filter = direct().withDomains("Trading").build();
    candidate(20, TABLE);

    // The other bindings are resolved from the direct tags; a valued assignment does not match.
    assign(TABLE, tag(20, "trading"), tag(40, "risk", "v"));
    DomainMember[] members = resolver.listMembers(METALAKE, finance, children, filter);
    assertEquals(1, members.length);
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.viaSubdomain("Trading")}, members[0].relations());
    verify(domainOperations)
        .listDirectTagsByObjectIds(eq(METALAKE), eq(MetadataObject.Type.TABLE), anyList());

    assign(TABLE, tag(20, "trading"), tag(40, "risk"));
    assertArrayEquals(
        new DomainRelation[] {
          DomainRelation.viaSubdomain("Risk"), DomainRelation.viaSubdomain("Trading")
        },
        resolver.listMembers(METALAKE, finance, children, filter)[0].relations());
  }

  @Test
  void testFilteredListingOnlyEnumeratesSelectedDomain() throws Exception {
    DomainEntity finance = domain(1, "Finance", null, 10L, null);
    DomainEntity trading = domain(2, "Trading", "Finance", 20L, null);
    DomainEntity tax = domain(3, "Tax", "Finance", 30L, "tax");
    DomainEntity[] children = {trading, tax};
    DomainMemberFilter filter = direct().withDomains("Trading").withNameContains("cat.db").build();
    assertEquals(0, resolver.listMembers(METALAKE, finance, children, filter).length);
    verify(relations, never())
        .listEntitiesByRelation(
            eq(SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL),
            any(NameIdentifier.class),
            any(Entity.EntityType.class));

    verify(domainOperations, never()).listDirectTagsByObjectIds(anyString(), any(), anyList());
    MetadataObject second = object("cat.db.volumes", MetadataObject.Type.TABLE);
    MetadataObject removed = object("cat.db.removed", MetadataObject.Type.TABLE);
    candidate(20, TABLE, second, removed);
    assign(TABLE, tag(20, "trading"), tag(30, "dept", "tax"));
    assign(second, tag(20, "trading"));
    assign(removed, tag(30, "dept", "tax"));
    DomainMember[] members = resolver.listMembers(METALAKE, finance, children, filter);
    verify(domainOperations)
        .listDirectTagsByObjectIds(
            METALAKE,
            MetadataObject.Type.TABLE,
            Arrays.asList(objectIds.get(TABLE), objectIds.get(second), objectIds.get(removed)));
    assertArrayEquals(new MetadataObject[] {TABLE, second}, objects(members));
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.viaSubdomain("Trading")}, members[1].relations());
    assertArrayEquals(
        new DomainRelation[] {
          DomainRelation.viaSubdomain("Tax"), DomainRelation.viaSubdomain("Trading")
        },
        members[0].relations());
    verify(domainOperations, times(2))
        .listDomainAssignments(
            eq(METALAKE), eq(List.of(trading)), any(), eq(Collections.emptyMap()));
  }

  @Test
  void testFilteredListingSkipsTagLookupWhenOtherDomainsAreUnbound() throws Exception {
    DomainEntity finance = domain(1, "Finance", null, null, null);
    DomainEntity trading = domain(2, "Trading", "Finance", 20L, null);
    DomainEntity tax = domain(3, "Tax", "Finance", null, null);
    candidate(20, TABLE);
    DomainMember[] members =
        resolver.listMembers(
            METALAKE,
            finance,
            new DomainEntity[] {trading, tax},
            direct().withDomains("Trading").build());
    assertArrayEquals(new MetadataObject[] {TABLE}, objects(members));
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.viaSubdomain("Trading")}, members[0].relations());
    verify(domainOperations, never()).listDirectTagsByObjectIds(anyString(), any(), anyList());
  }

  @Test
  void testDirectAndExpandedModesOnTheSameAssignments() throws Exception {
    DomainEntity finance = domain(1, "Finance", null, 10L, "finance");
    DomainEntity[] domains = {finance};
    candidate(10, SCHEMA);
    assign(SCHEMA, tag(10, "dept", "finance"));
    when(store.list(
            Namespace.of(METALAKE, "cat", "db"), TableEntity.class, Entity.EntityType.TABLE))
        .thenReturn(
            Collections.singletonList(
                TableEntity.builder()
                    .withId(6L)
                    .withName("trades")
                    .withNamespace(Namespace.of(METALAKE, "cat", "db"))
                    .withAuditInfo(AUDIT)
                    .withColumns(Collections.emptyList())
                    .build()));

    DomainMember[] directMembers =
        resolver.listMembers(METALAKE, finance, domains, direct().build());
    assertArrayEquals(new MetadataObject[] {SCHEMA}, objects(directMembers));
    assertArrayEquals(new DomainRelation[] {DomainRelation.direct()}, directMembers[0].relations());

    DomainMember[] expanded = resolver.listMembers(METALAKE, finance, domains, all());
    assertArrayEquals(new MetadataObject[] {TABLE}, objects(expanded));
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.inherited(SCHEMA)}, expanded[0].relations());
  }

  @Test
  void testSemanticModelMembershipUsesIdentityForDirectAndInheritedMembers() throws Exception {
    DomainEntity finance = domain(1, "Finance", null, 10L, null);
    DomainEntity[] domains = {finance};
    MetadataObject directModel = object("cat.db.direct_draft", MetadataObject.Type.SEMANTIC_MODEL);
    MetadataObject inheritedModel =
        object("cat.db.inherited_draft", MetadataObject.Type.SEMANTIC_MODEL);
    candidate(10, SCHEMA, directModel);
    assign(SCHEMA, tag(10, "department"));
    assign(directModel, tag(10, "department"));
    when(store.listSemanticModelIdentifiers(Namespace.of(METALAKE, "cat", "db")))
        .thenReturn(
            List.of(
                NameIdentifier.of(METALAKE, "cat", "db", directModel.name()),
                NameIdentifier.of(METALAKE, "cat", "db", inheritedModel.name())));

    assertArrayEquals(
        new MetadataObject[] {SCHEMA, directModel},
        objects(resolver.listMembers(METALAKE, finance, domains, direct().build())));
    DomainMember[] expanded = resolver.listMembers(METALAKE, finance, domains, all());
    assertArrayEquals(new MetadataObject[] {directModel, inheritedModel}, objects(expanded));
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.inherited(SCHEMA)}, expanded[1].relations());
    verify(store).listSemanticModelIdentifiers(Namespace.of(METALAKE, "cat", "db"));
  }

  @Test
  void testDirectMembersStorageFailureAndUnknownScopes() throws Exception {
    DomainEntity finance = domain(1, "Finance", null, 10L, null);
    DomainEntity unbound = domain(2, "Unbound", null, null, null);
    assertEquals(
        0,
        resolver.listMembers(METALAKE, unbound, new DomainEntity[] {unbound}, direct().build())
            .length);
    assertEquals(
        0,
        resolver.listMembers(
                METALAKE, finance, new DomainEntity[0], direct().withDomains("unknown").build())
            .length);
    verifyNoInteractions(relations);
    when(domainOperations.listDomainAssignments(anyString(), anyList(), any(), any()))
        .thenThrow(new IOException("storage"));
    assertInstanceOf(
        IOException.class,
        assertThrows(
                RuntimeException.class,
                () ->
                    resolver.listMembers(
                        METALAKE, finance, new DomainEntity[] {finance}, direct().build()))
            .getCause());
  }

  @Test
  void testAllRelationsAndScopeFilters() {
    DomainEntity parent = domain(1, "Finance", null, 10L, null);
    DomainEntity child = domain(2, "Trading", "Finance", 20L, null);
    DomainEntity second = domain(3, "Tax", "Finance", 30L, null);
    DomainEntity[] domains = {parent, child, second};
    assign(SCHEMA, tag(10, "finance"));
    assign(TABLE, tag(20, "trading"), tag(30, "tax"));
    candidate(10, TABLE);
    candidate(20, TABLE);
    candidate(30, TABLE);
    DomainRelation[] expected = {
      DomainRelation.inherited(SCHEMA),
      DomainRelation.viaSubdomain("Tax"),
      DomainRelation.viaSubdomain("Trading")
    };
    for (DomainMemberFilter filter :
        Arrays.asList(
            all(),
            DomainMemberFilter.builder().withExpand(true).withDomains("Finance").build(),
            DomainMemberFilter.builder().withExpand(true).withDomains("Trading").build(),
            DomainMemberFilter.builder().withExpand(true).withDomains("Tax", "Trading").build())) {
      DomainMember[] members = resolver.listMembers(METALAKE, parent, domains, filter);
      assertEquals(1, members.length);
      assertEquals(TABLE, members[0].object());
      assertArrayEquals(expected, members[0].relations());
    }
    assertEquals(
        0,
        resolver.listMembers(
                METALAKE,
                parent,
                domains,
                DomainMemberFilter.builder().withExpand(true).withDomains("missing").build())
            .length);
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.direct()},
        resolver.listMembers(METALAKE, child, domains, all())[0].relations());
    DomainEntity[] reverse = listDomains(METALAKE, TABLE, domains);
    assertEquals(3, reverse.length);
    assertArrayEquals(expected, reverse[0].relations());
    assertEquals(0, parent.relations().length);
  }

  @Test
  void testValueOverrideCaseAndNoValueAssignment() {
    DomainEntity finance = domain(1, "Finance", null, 10L, "finance");
    DomainEntity hr = domain(2, "HR", null, 10L, "hr");
    DomainEntity upper = domain(3, "Upper", null, 10L, "Finance");
    DomainEntity[] domains = {finance, hr, upper};
    candidate(10, TABLE);
    assign(SCHEMA, tag(10, "dept", "finance"));
    assign(TABLE, tag(10, "dept", "hr"));
    assertEquals(0, resolver.listMembers(METALAKE, finance, domains, all()).length);
    assertEquals("HR", listDomains(METALAKE, TABLE, domains)[0].name());
    assign(TABLE, tag(10, "dept", "finance", "hr"));
    assertEquals(2, listDomains(METALAKE, TABLE, domains).length);
    assertEquals(0, resolver.listMembers(METALAKE, upper, domains, all()).length);
    assign(TABLE, tag(10, "dept"));
    assertEquals(0, listDomains(METALAKE, TABLE, domains).length);
    assertEquals(0, resolver.listMembers(METALAKE, finance, domains, all()).length);
    DomainEntity noValue = domain(4, "NoValue", null, 10L, null);
    assertEquals(1, listDomains(METALAKE, TABLE, new DomainEntity[] {noValue}).length);
    assign(TABLE, tag(10, "dept", "other"));
    assertEquals(
        0, resolver.listMembers(METALAKE, noValue, new DomainEntity[] {noValue}, all()).length);
    assertEquals(0, listDomains(METALAKE, TABLE, new DomainEntity[] {noValue}).length);
  }

  @Test
  void testBindingWithoutValueMatchesOnlyAssignmentsWithoutValue() {
    DomainEntity dept = domain(1, "Dept", null, 10L, null);
    DomainEntity[] domains = {dept};
    candidate(10, TABLE);
    // An assignment with a value does not match a binding without a value.
    assign(SCHEMA, tag(10, "dept", "finance"));
    assertEquals(0, resolver.listMembers(METALAKE, dept, domains, all()).length);
    assertEquals(0, listDomains(METALAKE, TABLE, domains).length);
    // An inherited assignment without a value matches.
    assign(SCHEMA, tag(10, "dept"));
    assertEquals(1, resolver.listMembers(METALAKE, dept, domains, all()).length);
    assertEquals("Dept", listDomains(METALAKE, TABLE, domains)[0].name());
    // A nearer assignment with a value overrides it, so the object is no longer a member.
    assign(TABLE, tag(10, "dept", "hr"));
    assertEquals(0, resolver.listMembers(METALAKE, dept, domains, all()).length);
    assertEquals(0, listDomains(METALAKE, TABLE, domains).length);
    assign(TABLE, tag(10, "dept"));
    assertEquals(1, resolver.listMembers(METALAKE, dept, domains, all()).length);
    assertEquals(1, listDomains(METALAKE, TABLE, domains).length);
  }

  @Test
  void testIdNotNameAndMissingBinding() {
    DomainEntity domain = domain(1, "Finance", null, 10L, null);
    candidate(10, TABLE);
    assign(TABLE, tag(20, "finance"));
    assertEquals(
        0, resolver.listMembers(METALAKE, domain, new DomainEntity[] {domain}, all()).length);
    assertEquals(0, listDomains(METALAKE, TABLE, new DomainEntity[] {domain}).length);
    assign(TABLE, tag(10, "renamed"));
    assertEquals(
        1, resolver.listMembers(METALAKE, domain, new DomainEntity[] {domain}, all()).length);
    DomainEntity unbound = domain(2, "Unbound", null, null, null);
    assertEquals(
        0, resolver.listMembers(METALAKE, unbound, new DomainEntity[] {unbound}, all()).length);
    assertEquals(0, listDomains(METALAKE, TABLE, new DomainEntity[] {unbound}).length);
  }

  @Test
  void testCatalogExpansionAndLeafFilters() throws Exception {
    DomainEntity domain = domain(1, "Finance", null, 10L, null);
    DomainEntity[] domains = {domain};
    candidate(
        10,
        CATALOG,
        SCHEMA,
        TABLE,
        object("cat.db.trades.column", MetadataObject.Type.COLUMN),
        object("cat.db.func", MetadataObject.Type.FUNCTION));
    assign(CATALOG, tag(10, "finance"));
    when(store.list(Namespace.of(METALAKE, "cat"), SchemaEntity.class, Entity.EntityType.SCHEMA))
        .thenReturn(
            Collections.singletonList(
                SchemaEntity.builder()
                    .withId(5L)
                    .withName("db")
                    .withNamespace(Namespace.of(METALAKE, "cat"))
                    .withAuditInfo(AUDIT)
                    .build()));
    when(store.list(
            Namespace.of(METALAKE, "cat", "db"), TableEntity.class, Entity.EntityType.TABLE))
        .thenReturn(
            Collections.singletonList(
                TableEntity.builder()
                    .withId(6L)
                    .withName("trades")
                    .withNamespace(Namespace.of(METALAKE, "cat", "db"))
                    .withAuditInfo(AUDIT)
                    .withColumns(Collections.emptyList())
                    .build()));
    DomainMember[] members =
        resolver.listMembers(
            METALAKE,
            domain,
            domains,
            DomainMemberFilter.builder()
                .withExpand(true)
                .withTypes(MetadataObject.Type.TABLE)
                .withNameContains("CAT.DB.TRA")
                .build());
    assertEquals(1, members.length);
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.inherited(CATALOG)}, members[0].relations());
    assertEquals(
        0,
        resolver.listMembers(
                METALAKE,
                domain,
                domains,
                DomainMemberFilter.builder().withExpand(true).withNameContains("absent").build())
            .length);
    assertEquals(
        0,
        resolver.listMembers(
                METALAKE,
                domain,
                domains,
                DomainMemberFilter.builder()
                    .withExpand(true)
                    .withTypes(MetadataObject.Type.MODEL)
                    .build())
            .length);
  }

  @ParameterizedTest
  @ValueSource(strings = {":", "::"})
  void testHierarchicalSchemaExpansionAndOverride(String separator) throws Exception {
    try (MockedStatic<HierarchicalSchemaUtil> hierarchy =
        mockStatic(HierarchicalSchemaUtil.class, CALLS_REAL_METHODS)) {
      hierarchy.when(HierarchicalSchemaUtil::schemaSeparator).thenReturn(separator);
      MetadataObject ancestor = object("cat.a", MetadataObject.Type.SCHEMA);
      MetadataObject childSchema = object("cat.a" + separator + "b", MetadataObject.Type.SCHEMA);
      MetadataObject childTable =
          object(childSchema.fullName() + ".trades", MetadataObject.Type.TABLE);
      SchemaEntity descendant =
          SchemaEntity.builder()
              .withId(5L)
              .withName(childSchema.name())
              .withNamespace(Namespace.of(METALAKE, "cat"))
              .withAuditInfo(AUDIT)
              .build();
      when(store.listDescendantSchemas(MetadataObjectUtil.toEntityIdent(METALAKE, ancestor)))
          .thenReturn(Collections.singletonList(descendant));
      when(store.list(
              Namespace.of(METALAKE, "cat", childSchema.name()),
              TableEntity.class,
              Entity.EntityType.TABLE))
          .thenReturn(
              Collections.singletonList(
                  TableEntity.builder()
                      .withId(6L)
                      .withName("trades")
                      .withNamespace(Namespace.of(METALAKE, "cat", childSchema.name()))
                      .withAuditInfo(AUDIT)
                      .withColumns(Collections.emptyList())
                      .build()));
      DomainEntity finance = domain(1, "Finance", null, 10L, "finance");
      candidate(10, ancestor);
      assign(ancestor, tag(10, "dept", "finance"));
      DomainMemberFilter filter =
          DomainMemberFilter.builder()
              .withExpand(true)
              .withTypes(MetadataObject.Type.TABLE)
              .build();
      DomainMember[] members = resolver.listMembers(METALAKE, finance, new DomainEntity[0], filter);
      assertEquals(1, members.length);
      assertEquals(childTable, members[0].object());
      assertArrayEquals(
          new DomainRelation[] {DomainRelation.inherited(ancestor)}, members[0].relations());
      assertEquals(1, listDomains(METALAKE, childTable, new DomainEntity[] {finance}).length);
      assign(childSchema, tag(10, "dept", "hr"));
      assertEquals(0, resolver.listMembers(METALAKE, finance, new DomainEntity[0], filter).length);
      assertEquals(0, listDomains(METALAKE, childTable, new DomainEntity[] {finance}).length);
    }
  }

  @Test
  void testUnknownScopesReturnEmptyWithoutEnumeratingMembers() {
    DomainEntity finance = domain(1, "Finance", null, 10L, "finance");
    DomainMemberFilter filter =
        DomainMemberFilter.builder().withExpand(true).withDomains("unknown", "Secret").build();
    assertEquals(0, resolver.listMembers(METALAKE, finance, new DomainEntity[0], filter).length);
    verifyNoInteractions(relations);
  }

  @Test
  void testSupportedLeafTypesAndReverseRejections() {
    DomainEntity domain = domain(1, "Finance", null, 10L, null);
    DomainEntity[] domains = {domain};
    assign(SCHEMA, tag(10, "finance"));
    for (MetadataObject.Type type : DomainMember.SUPPORTED_TYPES) {
      MetadataObject leaf = object("cat.db.asset", type);
      candidate(10, leaf);
      assertEquals(1, resolver.listMembers(METALAKE, domain, domains, all()).length);
      assertEquals(1, listDomains(METALAKE, leaf, domains).length);
    }
    for (MetadataObject object :
        Arrays.asList(
            CATALOG,
            SCHEMA,
            object("cat.db.func", MetadataObject.Type.FUNCTION),
            object("Finance", MetadataObject.Type.DOMAIN))) {
      assertThrows(IllegalArgumentException.class, () -> listDomains(METALAKE, object, domains));
    }
    assertThrows(IllegalArgumentException.class, () -> listDomains(METALAKE, null, domains));
  }

  @Test
  void testExpandedMembersShareAncestorReadsAndSkipDroppedCandidates() throws Exception {
    DomainEntity domain = domain(1, "Finance", null, 10L, null);
    MetadataObject second = object("cat.db.volumes", MetadataObject.Type.TABLE);
    candidate(10, TABLE, second);
    assign(SCHEMA, tag(10, "finance"));
    DomainEntity[] children = {};
    assertArrayEquals(
        new MetadataObject[] {TABLE, second},
        objects(resolver.listMembers(METALAKE, domain, children, all())));
    verify(relations)
        .batchListEntitiesByRelation(
            SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
            List.of(NameIdentifier.of(METALAKE, "cat", "db")),
            Entity.EntityType.SCHEMA);
    metadataObjects
        .when(() -> MetadataObjectUtil.checkMetadataObject(METALAKE, second))
        .thenThrow(new NoSuchMetadataObjectException("dropped"));
    assertArrayEquals(
        new MetadataObject[] {TABLE},
        objects(resolver.listMembers(METALAKE, domain, children, all())));
  }

  @Test
  void testDroppedCandidateAndStorageFailure() throws Exception {
    DomainEntity domain = domain(1, "Finance", null, 10L, null);
    candidate(10, TABLE);
    metadataObjects
        .when(() -> MetadataObjectUtil.checkMetadataObject(METALAKE, TABLE))
        .thenThrow(new NoSuchMetadataObjectException("dropped"));
    assertEquals(
        0, resolver.listMembers(METALAKE, domain, new DomainEntity[] {domain}, all()).length);
    assertThrows(
        NoSuchMetadataObjectException.class,
        () -> listDomains(METALAKE, TABLE, new DomainEntity[] {domain}));
    when(domainOperations.listDomainAssignments(anyString(), anyList(), any(), any()))
        .thenThrow(new IOException("storage"));
    assertInstanceOf(
        IOException.class,
        assertThrows(
                RuntimeException.class,
                () -> resolver.listMembers(METALAKE, domain, new DomainEntity[] {domain}, all()))
            .getCause());
  }

  @Test
  void testReverseLookupSkipsUnboundTagsAndOnlyReadsMatchingParents() throws Exception {
    assertEquals(0, resolver.listDomains(METALAKE, TABLE).length);
    verify(domainOperations, never()).listDomainsByBackingTagIds(anyString(), anyList());
    DomainEntity parent = domain(1, "Finance", null, null, null);
    DomainEntity child = domain(2, "Trading", "Finance", 20L, null);
    DomainEntity unrelated = domain(3, "Unrelated", null, 30L, null);
    assign(TABLE, tag(20, "trading"));
    DomainEntity[] result =
        listDomains(METALAKE, TABLE, new DomainEntity[] {parent, child, unrelated});
    assertEquals(2, result.length);
    verify(domainOperations).listDomainsByBackingTagIds(METALAKE, Collections.singletonList(20L));
    verify(store)
        .batchGet(
            Collections.singletonList(NameIdentifierUtil.ofDomain(METALAKE, "Finance")),
            Entity.EntityType.DOMAIN,
            DomainEntity.class);
    verify(store, never()).list(any(), eq(DomainEntity.class), eq(Entity.EntityType.DOMAIN));
    assertArrayEquals(
        new DomainRelation[] {DomainRelation.viaSubdomain("Trading")}, result[0].relations());
    when(domainOperations.listDomainsByBackingTagIds(anyString(), anyList()))
        .thenThrow(new IOException("failed"));
    assertInstanceOf(
        IOException.class,
        assertThrows(RuntimeException.class, () -> resolver.listDomains(METALAKE, TABLE))
            .getCause());
  }

  @Test
  void testDefensiveRelationCopies() {
    DomainRelation[] relations = {DomainRelation.direct()};
    DomainMemberInfo member = new DomainMemberInfo(TABLE, relations);
    DomainEntity result =
        domain(1, "Finance", null, 10L, null).toBuilder().withRelations(relations).build();
    relations[0] = DomainRelation.inherited(SCHEMA);
    member.relations()[0] = DomainRelation.inherited(CATALOG);
    result.relations()[0] = DomainRelation.inherited(CATALOG);
    assertEquals(DomainRelation.direct(), member.relations()[0]);
    assertEquals(DomainRelation.direct(), result.relations()[0]);
  }

  private DomainEntity[] listDomains(
      String metalake, MetadataObject object, DomainEntity[] domainFixtures) {
    try {
      when(domainOperations.listDomainsByBackingTagIds(eq(metalake), anyList()))
          .thenAnswer(
              call -> {
                List<Long> tagIds = call.getArgument(1);
                return Arrays.stream(domainFixtures)
                    .filter(domain -> tagIds.contains(domain.backingTagId()))
                    .collect(Collectors.toList());
              });
      when(store.batchGet(anyList(), eq(Entity.EntityType.DOMAIN), eq(DomainEntity.class)))
          .thenAnswer(
              call -> {
                List<NameIdentifier> parents = call.getArgument(0);
                return Arrays.stream(domainFixtures)
                    .filter(
                        domain ->
                            parents.stream()
                                .anyMatch(parent -> parent.name().equals(domain.name())))
                    .collect(Collectors.toList());
              });
    } catch (IOException e) {
      throw new AssertionError(e);
    }
    return resolver.listDomains(metalake, object);
  }

  private void assign(MetadataObject object, TagEntity... tags) {
    assignments.put(
        MetadataObjectUtil.toEntityIdent(METALAKE, object).toString(), Arrays.asList(tags));
  }

  private void candidate(long tagId, MetadataObject... objects) {
    candidates.put(tagId, entities(objects));
  }

  private void valuedCandidate(long tagId, String value, MetadataObject... objects) {
    valuedCandidates.put(tagId + "=" + value, entities(objects));
  }

  private List<GenericEntity> entities(MetadataObject... objects) {
    List<GenericEntity> entities = new ArrayList<>();
    for (MetadataObject object : objects) {
      long id = objectIds.computeIfAbsent(object, ignored -> 100L + objectIds.size());
      candidateObjects.put(id, object);
      entities.add(
          GenericEntity.builder()
              .withId(id)
              .withName(object.fullName())
              .withEntityType(Entity.EntityType.valueOf(object.type().name()))
              .build());
    }
    return entities;
  }

  /** Lists expanded members, the behavior these tests cover unless they say otherwise. */
  private static DomainMemberFilter all() {
    return DomainMemberFilter.builder().withExpand(true).build();
  }

  private static DomainMemberFilter.Builder direct() {
    return DomainMemberFilter.builder();
  }

  private static MetadataObject[] objects(DomainMember[] members) {
    return Arrays.stream(members).map(DomainMember::object).toArray(MetadataObject[]::new);
  }

  private static MetadataObject object(String name, MetadataObject.Type type) {
    return MetadataObjects.parse(name, type);
  }

  private static DomainEntity domain(
      long id, String name, String parent, Long tagId, String value) {
    return DomainEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(Namespace.of(METALAKE))
        .withStatus(Domain.Status.DRAFT)
        .withParent(parent)
        .withBackingTagId(tagId)
        .withBackingTagName(tagId == null ? null : "tag")
        .withBackingTagValue(value)
        .withProperties(Collections.emptyMap())
        .withAuditInfo(AUDIT)
        .build();
  }

  private static TagEntity tag(long id, String name, String... values) {
    return TagEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(Namespace.of(METALAKE))
        .withProperties(Collections.emptyMap())
        .withAuditInfo(AUDIT)
        .withAssignment(
            values.length == 0 ? TagAssignment.noValue() : TagAssignment.ofValues(values))
        .build();
  }
}

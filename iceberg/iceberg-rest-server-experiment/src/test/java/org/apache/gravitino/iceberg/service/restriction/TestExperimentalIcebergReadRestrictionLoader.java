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
package org.apache.gravitino.iceberg.service.restriction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AccessControlDispatcher;
import org.apache.gravitino.authorization.Group;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;
import org.apache.gravitino.iceberg.service.authorization.IcebergRESTServerContext;
import org.apache.gravitino.iceberg.service.provider.IcebergConfigProvider;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.ObjectPolicyResolver;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.policy.PolicyDispatcher;
import org.apache.gravitino.policy.sql.PolicyAttributeAllowlists;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.iceberg.Labels;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.BoundLiteralPredicate;
import org.apache.iceberg.rest.RemoteSigningConfig;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.restrictions.ReadRestrictions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** Tests effective policy resolution into one load-table read restriction. */
public class TestExperimentalIcebergReadRestrictionLoader {

  private static final PolicyAttributeAllowlists ALLOWLISTS = attributeAllowlists();
  private static final String METALAKE = "metalake";
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "region", Types.StringType.get()),
          Types.NestedField.optional(3, "owner", Types.StringType.get()));

  @Test
  void testServiceLoaderDiscoversExperimentalImplementation() {
    assertInstanceOf(
        ExperimentalIcebergReadRestrictionLoader.class, IcebergReadRestrictionLoader.load());
  }

  @Test
  void testEnabledWithPolicyDispatcherEvenWhenAuthorizationIsDisabled() throws Exception {
    GravitinoEnv environment = GravitinoEnv.getInstance();
    PolicyDispatcher original = environment.internalPolicyDispatcher();
    AccessControlDispatcher originalAccessControl = environment.internalAccessControlDispatcher();
    ExperimentalIcebergReadRestrictionLoader loader =
        new ExperimentalIcebergReadRestrictionLoader();
    try {
      FieldUtils.writeField(environment, "internalPolicyDispatcher", null, true);
      FieldUtils.writeField(environment, "internalAccessControlDispatcher", null, true);
      assertFalse(loader.enabled());

      FieldUtils.writeField(
          environment, "internalPolicyDispatcher", mock(PolicyDispatcher.class), true);
      assertTrue(loader.enabled());

      FieldUtils.writeField(
          environment,
          "internalAccessControlDispatcher",
          mock(AccessControlDispatcher.class),
          true);
      assertTrue(loader.enabled());

      FieldUtils.writeField(environment, "internalPolicyDispatcher", null, true);
      assertFalse(loader.enabled());
    } finally {
      FieldUtils.writeField(environment, "internalPolicyDispatcher", original, true);
      FieldUtils.writeField(
          environment, "internalAccessControlDispatcher", originalAccessControl, true);
    }
  }

  @Test
  void testPreservesOptionalFieldsAfterSnapshotFiltering() {
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), "s3://bucket/table", Collections.emptyMap());
    RemoteSigningConfig remoteSigningConfig = mock(RemoteSigningConfig.class);
    Labels labels = mock(Labels.class);
    LoadTableResponse original =
        LoadTableResponse.builder()
            .withTableMetadata(metadata)
            .withRemoteSigningConfig(remoteSigningConfig)
            .withLabels(labels)
            .build();
    LoadTableResponse filtered = LoadTableResponse.builder().withTableMetadata(metadata).build();

    LoadTableResponse result =
        new ExperimentalIcebergReadRestrictionLoader()
            .preserveSnapshotFilteredFields(original, filtered);

    assertSame(metadata, result.tableMetadata());
    assertSame(remoteSigningConfig, result.remoteSigningConfig());
    assertSame(labels, result.labels());
  }

  @Test
  void testLoadWithoutPolicyDispatcherReturnsOriginalResponse() throws Exception {
    LoadTableResponse response = response(SCHEMA);

    IcebergReadRestrictionLoader.Result result =
        load(null, TableIdentifier.of("schema", "table"), response);

    assertSame(response, result.response());
    assertFalse(result.etagSeed().isPresent());
  }

  @Test
  void testLoadWithoutAuthorizationFailsBeforeResolvingPolicies() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class);
    LoadTableResponse response = response(SCHEMA);

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () ->
                load(
                    dispatcher,
                    null,
                    METALAKE,
                    "catalog",
                    TableIdentifier.of("schema", "table"),
                    response));

    assertEquals(
        "Iceberg read restrictions require authorization; set gravitino.authorization.enable=true",
        exception.getMessage());
    verifyNoInteractions(dispatcher);
  }

  @Test
  void testLoadWithoutApplicablePoliciesQueriesTableAndColumns() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);
    when(dispatcher.listPolicyInfosForMetadataObject(eq(METALAKE), any(MetadataObject.class)))
        .thenReturn(new PolicyEntity[0]);
    LoadTableResponse response = response(SCHEMA);

    IcebergReadRestrictionLoader.Result result =
        load(dispatcher, TableIdentifier.of("schema", "table"), response);

    assertSame(response, result.response());
    assertFalse(result.etagSeed().isPresent());
    ArgumentCaptor<MetadataObject> objects = ArgumentCaptor.forClass(MetadataObject.class);
    verify(dispatcher, times(4)).listPolicyInfosForMetadataObject(eq(METALAKE), objects.capture());
    verify(dispatcher, times(1)).listPolicyInfosForMetadataObjects(eq(METALAKE), any());
    assertEquals(MetadataObject.Type.TABLE, objects.getAllValues().get(0).type());
    for (int index = 1; index < 4; index++) {
      assertEquals(MetadataObject.Type.COLUMN, objects.getAllValues().get(index).type());
    }
  }

  @Test
  void testLoadBuildsRestrictedResponseAndSeed() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);
    when(dispatcher.listPolicyInfosForMetadataObject(eq(METALAKE), any(MetadataObject.class)))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(1);
              if (object.type() == MetadataObject.Type.TABLE) {
                return new PolicyEntity[] {
                  rowPolicy(1, "regional", "(region STRING) RETURNS BOOLEAN -> region = 'US'")
                };
              }
              if (object.type() == MetadataObject.Type.COLUMN && "region".equals(object.name())) {
                return new PolicyEntity[] {
                  maskPolicy(
                      2, "regional_mask", "(value STRING) RETURNS STRING -> show_last_4(value)")
                };
              }
              return new PolicyEntity[0];
            });
    RemoteSigningConfig remoteSigningConfig = mock(RemoteSigningConfig.class);
    Labels labels = mock(Labels.class);
    LoadTableResponse response =
        LoadTableResponse.builder()
            .withTableMetadata(response(SCHEMA).tableMetadata())
            .addAllConfig(Collections.singletonMap("test", "value"))
            .withRemoteSigningConfig(remoteSigningConfig)
            .withLabels(labels)
            .build();

    IcebergReadRestrictionLoader.Result result =
        load(dispatcher, TableIdentifier.of("schema", "table"), response);

    assertNotNull(result.response().readRestrictions().rowFilter());
    assertEquals(1, result.response().readRestrictions().columnProjections().size());
    assertEquals(2, result.response().readRestrictions().columnProjections().get(0).fieldId());
    assertTrue(result.etagSeed().isPresent());
    assertSame(response.tableMetadata(), result.response().tableMetadata());
    assertEquals(response.config(), result.response().config());
    assertSame(remoteSigningConfig, result.response().remoteSigningConfig());
    assertSame(labels, result.response().labels());
  }

  @Test
  void testAttributeChangesInvalidateTheRestrictionSeedForTheSameUser() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);
    when(dispatcher.listPolicyInfosForMetadataObject(eq(METALAKE), any(MetadataObject.class)))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(1);
              if (object.type() == MetadataObject.Type.TABLE) {
                return new PolicyEntity[] {
                  rowPolicy(
                      1,
                      "regional",
                      "(region STRING) RETURNS BOOLEAN -> region = user_attribute('country')")
                };
              }
              if ("owner".equals(object.name())) {
                return new PolicyEntity[] {
                  maskPolicy(
                      2,
                      "owner_mask",
                      "(value STRING) RETURNS STRING -> CASE WHEN request_attribute('client_id') = 'portal' THEN value ELSE NULL END")
                };
              }
              return new PolicyEntity[0];
            });
    LoadTableResponse response = response(SCHEMA);
    TableIdentifier table = TableIdentifier.of("schema", "table");
    UserPrincipal alice = new UserPrincipal("alice");
    Map<String, String> country = Map.of("country", "CA");
    Map<String, String> portal = Map.of("client_id", "portal");
    String seed =
        PrincipalUtils.doAs(
            alice.withAttributes(country, portal),
            () -> load(dispatcher, table, response).etagSeed().orElseThrow());
    for (UserPrincipal session :
        new UserPrincipal[] {
          alice.withAttributes(country, Map.of("client_id", "editor")),
          alice.withAttributes(Map.of("country", "US"), portal)
        }) {
      String other =
          PrincipalUtils.doAs(
              session, () -> load(dispatcher, table, response).etagSeed().orElseThrow());
      assertNotEquals(seed, other);
    }
    assertThrows(
        IllegalStateException.class,
        () ->
            PrincipalUtils.doAs(
                alice.withAttributes(country, Map.of()), () -> load(dispatcher, table, response)));
  }

  @Test
  void testLoadRejectsDottedTableNameWithPolicyDispatcher() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);

    IllegalNameIdentifierException exception =
        assertThrows(
            IllegalNameIdentifierException.class,
            () ->
                load(
                    dispatcher, TableIdentifier.of("schema", "table.with.dots"), response(SCHEMA)));

    assertTrue(exception.getMessage().contains("table.with.dots"));
  }

  @Test
  void testLoadRejectsDottedColumnNameWithPolicyDispatcher() throws Exception {
    Schema schema = new Schema(Types.NestedField.optional(1, "a.b", Types.StringType.get()));
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);
    when(dispatcher.listPolicyInfosForMetadataObject(eq(METALAKE), any(MetadataObject.class)))
        .thenReturn(new PolicyEntity[0]);

    IllegalNameIdentifierException exception =
        assertThrows(
            IllegalNameIdentifierException.class,
            () -> load(dispatcher, TableIdentifier.of("schema", "table"), response(schema)));

    assertTrue(exception.getMessage().contains("a.b"));
  }

  @Test
  void testLoadRejectsDottedAncestorNamesWithPolicyDispatcher() throws Exception {
    PolicyDispatcher dispatcher = mock(PolicyDispatcher.class, CALLS_REAL_METHODS);
    TableIdentifier table = TableIdentifier.of("schema", "table");

    IllegalNameIdentifierException metalakeError =
        assertThrows(
            IllegalNameIdentifierException.class,
            () -> load(dispatcher, "metalake.with.dots", "catalog", table, response(SCHEMA)));
    IllegalNameIdentifierException catalogError =
        assertThrows(
            IllegalNameIdentifierException.class,
            () -> load(dispatcher, METALAKE, "catalog.with.dots", table, response(SCHEMA)));
    IllegalNameIdentifierException schemaError =
        assertThrows(
            IllegalNameIdentifierException.class,
            () ->
                load(
                    dispatcher,
                    METALAKE,
                    "catalog",
                    TableIdentifier.of("schema.with.dots", "table"),
                    response(SCHEMA)));

    assertTrue(metalakeError.getMessage().contains("metalake.with.dots"));
    assertTrue(catalogError.getMessage().contains("catalog.with.dots"));
    assertTrue(schemaError.getMessage().contains("schema.with.dots"));
  }

  @Test
  void testResolvesAndDeduplicatesCanonicalPolicies() {
    PolicyEntity[] rowPolicies =
        new PolicyEntity[] {
          rowPolicy(
              1,
              "first",
              "(region STRING, id INTEGER) RETURNS BOOLEAN -> region = 'US' AND id IN (2, 1)"),
          rowPolicy(
              2,
              "second",
              "(id INTEGER, region STRING) RETURNS BOOLEAN -> id IN (1, 2) AND region = 'US'")
        };
    Map<Integer, PolicyEntity[]> columnPolicies = new LinkedHashMap<>();
    columnPolicies.put(
        2,
        new PolicyEntity[] {
          maskPolicy(3, "mask_one", "(value STRING) RETURNS STRING -> show_last_4(value)"),
          maskPolicy(4, "mask_two", "(value STRING) RETURNS STRING -> show_last_4(value)")
        });

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            rowPolicies, columnPolicies, SCHEMA, context("alice"));

    assertNotNull(restrictions.rowFilter());
    assertEquals(1, restrictions.columnProjections().size());
    assertEquals("show-last-4", restrictions.columnProjections().get(0).name());
    assertEquals(2, restrictions.columnProjections().get(0).fieldId());
  }

  @Test
  void testRejectsTableMaskOnIncompatibleFieldTypes() {
    PolicyEntity mask =
        maskPolicy(1, "string_mask", "(value STRING) RETURNS STRING -> show_last_4(value)");
    Map<Integer, PolicyEntity[]> policiesByField = new LinkedHashMap<>();
    for (int fieldId = 1; fieldId <= 3; fieldId++) {
      policiesByField.put(fieldId, new PolicyEntity[] {mask});
    }

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                    new PolicyEntity[0], policiesByField, SCHEMA, context("alice")));
    assertEquals(
        "Unable to resolve read restrictions for the requested table", exception.getMessage());
  }

  @Test
  void testRejectsReplaceWithNullOnRequiredField() {
    PolicyEntity mask =
        maskPolicy(1, "null_mask", "(value INTEGER) RETURNS INTEGER -> replace_with_null(value)");
    Map<Integer, PolicyEntity[]> policiesByField = new LinkedHashMap<>();
    policiesByField.put(1, new PolicyEntity[] {mask});
    policiesByField.put(2, new PolicyEntity[] {mask});

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ExperimentalIcebergReadRestrictionLoader.resolve(
                new PolicyEntity[0], policiesByField, SCHEMA, context("alice")));
  }

  @Test
  void testRejectsNullableMaskResultForRequiredColumn() {
    PolicyEntity mask =
        maskPolicy(
            1,
            "conditional_mask",
            "(value INTEGER) RETURNS INTEGER -> CASE WHEN TRUE THEN mask_to_fixed_value(value) ELSE replace_with_null(value) END");
    Map<Integer, PolicyEntity[]> policiesByField = new LinkedHashMap<>();
    policiesByField.put(1, new PolicyEntity[] {mask});

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ExperimentalIcebergReadRestrictionLoader.resolve(
                new PolicyEntity[0], policiesByField, SCHEMA, context("alice")));
  }

  @Test
  void testBindsSubjectForRowFilterAndMask() {
    PolicyEntity[] rowPolicies =
        new PolicyEntity[] {
          rowPolicy(1, "owner", "(owner STRING) RETURNS BOOLEAN -> owner = CURRENT_USER()")
        };
    Map<Integer, PolicyEntity[]> columnPolicies = new LinkedHashMap<>();
    columnPolicies.put(
        2,
        new PolicyEntity[] {
          maskPolicy(
              2,
              "conditional_mask",
              "(value STRING) RETURNS STRING -> CASE WHEN is_group_member('auditors') THEN show_last_4(value) ELSE replace_with_null(value) END")
        });

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            rowPolicies,
            columnPolicies,
            SCHEMA,
            context("alice", Collections.singletonMap("auditors", false)));

    BoundLiteralPredicate<?> rowFilter = (BoundLiteralPredicate<?>) restrictions.rowFilter();
    assertEquals(3, rowFilter.ref().fieldId());
    assertEquals("alice", rowFilter.literal().value().toString());
    assertEquals("replace-with-null", restrictions.columnProjections().get(0).name());
  }

  @Test
  void testRejectsDistinctRowFilters() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(1, "us", "(region STRING) RETURNS BOOLEAN -> region = 'US'"),
          rowPolicy(2, "eu", "(region STRING) RETURNS BOOLEAN -> region = 'EU'")
        };

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolve(
                    policies, Collections.emptyMap(), SCHEMA, context("alice")));
    assertEquals(
        "Conflicting row-filter policies apply to the requested table; only one distinct effective row-filter is supported",
        exception.getMessage());
  }

  @Test
  void testIgnoresAllowAllAlongsideRowFilter() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(1, "allow", "() RETURNS BOOLEAN -> TRUE"),
          rowPolicy(2, "us", "(region STRING) RETURNS BOOLEAN -> region = 'US'")
        };

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            policies, Collections.emptyMap(), SCHEMA, context("alice"));
    assertNotNull(restrictions.rowFilter());
  }

  @Test
  void testAllAllowAllRowFiltersAreUnrestricted() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(1, "first", "() RETURNS BOOLEAN -> TRUE"),
          rowPolicy(2, "second", "() RETURNS BOOLEAN -> TRUE")
        };

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            policies, Collections.emptyMap(), SCHEMA, context("alice"));
    assertTrue(restrictions.isEmpty());
  }

  @Test
  void testLoadErrorDoesNotExposePolicyContent() {
    PolicyEntity[] policies =
        new PolicyEntity[] {
          rowPolicy(
              1,
              "secret_policy",
              "(secret_column STRING) RETURNS BOOLEAN -> secret_column = 'secret_value'")
        };

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                    policies, Collections.emptyMap(), SCHEMA, context("alice")));
    assertEquals(
        "Unable to resolve read restrictions for the requested table", exception.getMessage());
    assertNull(exception.getCause());
  }

  @Test
  void testCustomPrincipalCannotSupplyRemovedAttributes() throws Exception {
    UserPrincipal principal =
        new UserPrincipal("alice")
            .withAttributes(Map.of("department", "HR"), Map.of("azp", "portal"));
    PrincipalUtils.doAs(
        principal,
        () -> {
          IcebergReadRestrictionConverter.BindingContext context =
              new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                  "alice", METALAKE, mock(AccessControlDispatcher.class), ALLOWLISTS);
          assertThrows(
              IllegalStateException.class,
              () ->
                  ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                      new PolicyEntity[] {
                        rowPolicy(
                            1,
                            "removed_user",
                            "() RETURNS BOOLEAN -> user_attribute('department') = 'HR'")
                      },
                      Collections.emptyMap(),
                      SCHEMA,
                      context));
          assertThrows(
              IllegalStateException.class,
              () ->
                  ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                      new PolicyEntity[0],
                      Map.of(
                          2,
                          new PolicyEntity[] {
                            maskPolicy(
                                2,
                                "removed_request",
                                "(value STRING) RETURNS STRING -> CASE WHEN request_attribute('azp') = 'portal' THEN value ELSE NULL END")
                          }),
                      SCHEMA,
                      context));
          return null;
        });
  }

  @Test
  void testAttributeSnapshotBelongsOnlyToTheEffectiveSubject() throws Exception {
    UserPrincipal alice =
        new UserPrincipal("alice")
            .withAttributes(Map.of("country", "CA"), Map.of("client_id", "portal"));
    UserPrincipal otherSession =
        new UserPrincipal("alice")
            .withAttributes(Map.of("country", "US"), Map.of("client_id", "editor"));
    AccessControlDispatcher dispatcher = mock(AccessControlDispatcher.class);
    IcebergReadRestrictionConverter.BindingContext snapshot =
        PrincipalUtils.doAs(
            alice,
            () ->
                new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                    "alice", METALAKE, dispatcher, ALLOWLISTS));
    PrincipalUtils.doAs(
        otherSession,
        () -> {
          assertEquals(Optional.of("CA"), snapshot.userAttribute("country"));
          assertEquals(Optional.of("portal"), snapshot.requestAttribute("client_id"));
          IcebergReadRestrictionConverter.BindingContext bob =
              new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                  "bob", METALAKE, dispatcher, ALLOWLISTS);
          assertTrue(bob.userAttribute("country").isEmpty());
          assertTrue(bob.requestAttribute("client_id").isEmpty());
          return null;
        });
  }

  @Test
  void testEmptyGroupsSelectNonMemberBranchIncludingUnrestrictedFallback() throws Exception {
    AccessControlDispatcher dispatcher = mock(AccessControlDispatcher.class);
    when(dispatcher.getGroup(METALAKE, "auditors")).thenReturn(mock(Group.class));

    PrincipalUtils.doAs(
        new UserPrincipal("alice"),
        () -> {
          IcebergReadRestrictionConverter.BindingContext bindingContext =
              new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                  "alice", METALAKE, dispatcher, ALLOWLISTS);
          ReadRestrictions unrestricted =
              ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                  new PolicyEntity[] {
                    rowPolicy(
                        1,
                        "restrict_members",
                        "() RETURNS BOOLEAN -> CASE WHEN is_group_member('auditors') THEN FALSE ELSE TRUE END")
                  },
                  Collections.emptyMap(),
                  SCHEMA,
                  bindingContext);
          assertTrue(unrestricted.isEmpty());

          ReadRestrictions restricted =
              ExperimentalIcebergReadRestrictionLoader.resolveForLoad(
                  new PolicyEntity[] {
                    rowPolicy(
                        2,
                        "restrict_non_members",
                        "(owner STRING) RETURNS BOOLEAN -> CASE WHEN is_group_member('auditors') THEN TRUE ELSE owner = CURRENT_USER() END")
                  },
                  Collections.emptyMap(),
                  SCHEMA,
                  bindingContext);
          assertNotNull(restricted.rowFilter());
          return null;
        });
  }

  @Test
  void testInconsistentIdentityDoesNotBecomeNonMembership() throws Exception {
    AccessControlDispatcher dispatcher = mock(AccessControlDispatcher.class);
    when(dispatcher.getGroup(METALAKE, "auditors")).thenReturn(mock(Group.class));

    Optional<Boolean> nonMember =
        PrincipalUtils.doAs(
            new UserPrincipal("alice"),
            () ->
                new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                        "alice", METALAKE, dispatcher, ALLOWLISTS)
                    .groupMembership("auditors"));
    Optional<Boolean> inconsistent =
        PrincipalUtils.doAs(
            new UserPrincipal("bob"),
            () ->
                new ExperimentalIcebergReadRestrictionLoader.IdentityBindingContext(
                        "alice", METALAKE, dispatcher, ALLOWLISTS)
                    .groupMembership("auditors"));

    assertEquals(Optional.of(false), nonMember);
    assertFalse(inconsistent.isPresent());
  }

  @Test
  void testIgnoresIdentityMasksAlongsideEffectiveMasks() {
    PolicyEntity identity = maskPolicy(1, "identity", "(value STRING) RETURNS STRING -> value");
    PolicyEntity mask =
        maskPolicy(2, "masked", "(value STRING) RETURNS STRING -> show_last_4(value)");
    Map<Integer, PolicyEntity[]> policies = new LinkedHashMap<>();
    policies.put(2, new PolicyEntity[] {identity, mask});
    policies.put(3, new PolicyEntity[] {mask, identity});

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            new PolicyEntity[0], policies, SCHEMA, context("alice"));

    assertEquals(2, restrictions.columnProjections().size());
    assertEquals(2, restrictions.columnProjections().get(0).fieldId());
    assertEquals(3, restrictions.columnProjections().get(1).fieldId());
    assertEquals("show-last-4", restrictions.columnProjections().get(0).name());
    assertEquals("show-last-4", restrictions.columnProjections().get(1).name());
  }

  @Test
  void testConditionalIdentityMaskDoesNotConflictWithEffectiveMask() {
    Map<Integer, PolicyEntity[]> policies =
        Collections.singletonMap(
            2,
            new PolicyEntity[] {
              maskPolicy(
                  1,
                  "conditional",
                  "(value STRING) RETURNS STRING -> CASE WHEN is_group_member('auditors') THEN show_first_4(value) ELSE value END"),
              maskPolicy(2, "masked", "(value STRING) RETURNS STRING -> show_last_4(value)")
            });

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            new PolicyEntity[0],
            policies,
            SCHEMA,
            context("alice", Collections.singletonMap("auditors", false)));

    assertEquals(1, restrictions.columnProjections().size());
    assertEquals(2, restrictions.columnProjections().get(0).fieldId());
    assertEquals("show-last-4", restrictions.columnProjections().get(0).name());
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolve(
                    new PolicyEntity[0],
                    policies,
                    SCHEMA,
                    context("alice", Collections.singletonMap("auditors", true))));
    assertTrue(exception.getMessage().contains("Conflicting column-mask"));
  }

  @Test
  void testAllIdentityMasksAreUnrestricted() {
    Map<Integer, PolicyEntity[]> policies =
        Collections.singletonMap(
            2,
            new PolicyEntity[] {
              maskPolicy(1, "identity", "(value STRING) RETURNS STRING -> value"),
              maskPolicy(
                  2,
                  "conditional",
                  "(value STRING) RETURNS STRING -> CASE WHEN is_group_member('auditors') THEN show_last_4(value) ELSE value END")
            });

    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            new PolicyEntity[0],
            policies,
            SCHEMA,
            context("alice", Collections.singletonMap("auditors", false)));

    assertTrue(restrictions.isEmpty());
  }

  @Test
  void testRejectsIdentityMaskWithIncompatibleFieldType() {
    Map<Integer, PolicyEntity[]> policies =
        Collections.singletonMap(
            1,
            new PolicyEntity[] {
              maskPolicy(1, "identity", "(value STRING) RETURNS STRING -> value")
            });

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ExperimentalIcebergReadRestrictionLoader.resolve(
                new PolicyEntity[0], policies, SCHEMA, context("alice")));
  }

  @Test
  void testRejectsDistinctMasksForOneField() {
    Map<Integer, PolicyEntity[]> policies = new LinkedHashMap<>();
    policies.put(
        2,
        new PolicyEntity[] {
          maskPolicy(1, "first", "(value STRING) RETURNS STRING -> show_first_4(value)"),
          maskPolicy(2, "last", "(value STRING) RETURNS STRING -> show_last_4(value)")
        });

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ExperimentalIcebergReadRestrictionLoader.resolve(
                    new PolicyEntity[0], policies, SCHEMA, context("alice")));
    assertTrue(exception.getMessage().contains("Conflicting column-mask"));
  }

  @Test
  void testOmitsConstantTrueRowFilter() {
    ReadRestrictions restrictions =
        ExperimentalIcebergReadRestrictionLoader.resolve(
            new PolicyEntity[] {rowPolicy(1, "allow", "() RETURNS BOOLEAN -> TRUE")},
            Collections.emptyMap(),
            SCHEMA,
            context("alice"));

    assertTrue(restrictions.isEmpty());
  }

  private static PolicyAttributeAllowlists attributeAllowlists() {
    Config config = new Config(false) {};
    config.set(Configs.OAUTH_USER_ATTRIBUTES, List.of("country"));
    config.set(Configs.OAUTH_REQUEST_ATTRIBUTES, List.of("client_id"));
    return new PolicyAttributeAllowlists(config);
  }

  private static PolicyEntity rowPolicy(long id, String name, String expression) {
    return policy(id, name, Policy.BuiltInType.ROW_FILTER, PolicyContents.rowFilter(expression));
  }

  private static LoadTableResponse response(Schema schema) {
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            schema, PartitionSpec.unpartitioned(), "s3://bucket/table", Collections.emptyMap());
    return LoadTableResponse.builder().withTableMetadata(metadata).build();
  }

  private static IcebergReadRestrictionLoader.Result load(
      PolicyDispatcher dispatcher, TableIdentifier table, LoadTableResponse response)
      throws Exception {
    return load(dispatcher, METALAKE, "catalog", table, response);
  }

  private static IcebergReadRestrictionLoader.Result load(
      PolicyDispatcher dispatcher,
      String metalake,
      String catalog,
      TableIdentifier table,
      LoadTableResponse response)
      throws Exception {
    return load(
        dispatcher, mock(AccessControlDispatcher.class), metalake, catalog, table, response);
  }

  private static IcebergReadRestrictionLoader.Result load(
      PolicyDispatcher dispatcher,
      AccessControlDispatcher accessControlDispatcher,
      String metalake,
      String catalog,
      TableIdentifier table,
      LoadTableResponse response)
      throws Exception {
    GravitinoEnv environment = GravitinoEnv.getInstance();
    PolicyAttributeAllowlists originalAllowlists = environment.policyAttributeAllowlists();
    PolicyDispatcher originalDispatcher = environment.internalPolicyDispatcher();
    AccessControlDispatcher originalAccessControl = environment.internalAccessControlDispatcher();
    Class<?> contextHolder =
        Class.forName(IcebergRESTServerContext.class.getName() + "$InstanceHolder");
    Object originalContext = FieldUtils.readStaticField(contextHolder, "INSTANCE", true);
    try {
      FieldUtils.writeField(environment, "policyAttributeAllowlists", ALLOWLISTS, true);
      FieldUtils.writeField(environment, "internalPolicyDispatcher", dispatcher, true);
      FieldUtils.writeField(
          environment, "internalAccessControlDispatcher", accessControlDispatcher, true);
      IcebergConfigProvider configProvider = mock(IcebergConfigProvider.class);
      when(configProvider.getMetalakeName()).thenReturn(metalake);
      IcebergRESTServerContext.create(configProvider, false, true, false, null);
      IcebergRequestContext request = mock(IcebergRequestContext.class);
      when(request.catalogName()).thenReturn(catalog);
      when(request.userName()).thenReturn("alice");
      return new ExperimentalIcebergReadRestrictionLoader().load(request, table, response);
    } finally {
      FieldUtils.writeField(environment, "policyAttributeAllowlists", originalAllowlists, true);
      FieldUtils.writeField(environment, "internalPolicyDispatcher", originalDispatcher, true);
      FieldUtils.writeField(
          environment, "internalAccessControlDispatcher", originalAccessControl, true);
      FieldUtils.writeStaticField(contextHolder, "INSTANCE", originalContext, true);
    }
  }

  @Test
  void testLoadRejectsRowFilterAndColumnMaskSelectorErrorsAndIgnoresUnrelatedErrors()
      throws Exception {
    PolicyEntity brokenRowFilter =
        rowPolicy(10L, "broken_row", "(region STRING) RETURNS BOOLEAN -> region = 'US'");
    PolicyEntity brokenColumnMask =
        maskPolicy(11L, "broken_mask", "(value STRING) RETURNS STRING -> show_last_4(value)");
    PolicyEntity validRowFilter =
        rowPolicy(12L, "valid_row", "(region STRING) RETURNS BOOLEAN -> region = 'US'");
    PolicyEntity brokenCustom =
        policy(
            13L,
            "broken_custom",
            Policy.BuiltInType.CUSTOM,
            PolicyContents.custom(
                Collections.singletonMap("k", "v"),
                Collections.singleton(MetadataObject.Type.TABLE),
                null));

    // Row-filter association error on the table must fail closed (reject the load).
    PolicyDispatcher rowErrorDispatcher = mock(PolicyDispatcher.class);
    when(rowErrorDispatcher.resolvePoliciesForMetadataObjects(eq(METALAKE), any()))
        .thenAnswer(
            invocation -> {
              List<MetadataObject> objects = invocation.getArgument(1);
              Map<MetadataObject, ObjectPolicyResolver.ResolutionResult> results =
                  new LinkedHashMap<>();
              for (MetadataObject object : objects) {
                if (object.type() == MetadataObject.Type.TABLE) {
                  results.put(
                      object,
                      new ObjectPolicyResolver.ResolutionResult(
                          new ObjectPolicyResolver.Match[0],
                          List.of(
                              new ObjectPolicyResolver.AssociationError(
                                  brokenRowFilter,
                                  NameIdentifierUtil.ofTag(METALAKE, "classification"),
                                  "{\"type\":\"EXPRESSION\",\"expression\":\"has_tag('missing')\"}",
                                  new IllegalStateException(
                                      "Tag 'missing' referenced by selector expression does not exist")))));
                } else {
                  results.put(object, ObjectPolicyResolver.ResolutionResult.EMPTY);
                }
              }
              return results;
            });
    IllegalStateException rowError =
        assertThrows(
            IllegalStateException.class,
            () ->
                load(rowErrorDispatcher, TableIdentifier.of("schema", "table"), response(SCHEMA)));
    assertEquals(
        "Unable to resolve read restrictions for the requested table", rowError.getMessage());

    // Column-mask association error on a column must fail closed (reject the load).
    PolicyDispatcher maskErrorDispatcher = mock(PolicyDispatcher.class);
    when(maskErrorDispatcher.resolvePoliciesForMetadataObjects(eq(METALAKE), any()))
        .thenAnswer(
            invocation -> {
              List<MetadataObject> objects = invocation.getArgument(1);
              Map<MetadataObject, ObjectPolicyResolver.ResolutionResult> results =
                  new LinkedHashMap<>();
              for (MetadataObject object : objects) {
                if (object.type() == MetadataObject.Type.COLUMN && "region".equals(object.name())) {
                  results.put(
                      object,
                      new ObjectPolicyResolver.ResolutionResult(
                          new ObjectPolicyResolver.Match[0],
                          List.of(
                              new ObjectPolicyResolver.AssociationError(
                                  brokenColumnMask,
                                  NameIdentifierUtil.ofTag(METALAKE, "classification"),
                                  "{corrupt",
                                  new IllegalArgumentException("Failed to deserialize")))));
                } else {
                  results.put(object, ObjectPolicyResolver.ResolutionResult.EMPTY);
                }
              }
              return results;
            });
    IllegalStateException maskError =
        assertThrows(
            IllegalStateException.class,
            () ->
                load(maskErrorDispatcher, TableIdentifier.of("schema", "table"), response(SCHEMA)));
    assertEquals(
        "Unable to resolve read restrictions for the requested table", maskError.getMessage());

    // Unrelated CUSTOM policy error must not disrupt valid row-filter resolution.
    PolicyDispatcher unrelatedErrorDispatcher = mock(PolicyDispatcher.class);
    when(unrelatedErrorDispatcher.resolvePoliciesForMetadataObjects(eq(METALAKE), any()))
        .thenAnswer(
            invocation -> {
              List<MetadataObject> objects = invocation.getArgument(1);
              Map<MetadataObject, ObjectPolicyResolver.ResolutionResult> results =
                  new LinkedHashMap<>();
              for (MetadataObject object : objects) {
                if (object.type() == MetadataObject.Type.TABLE) {
                  results.put(
                      object,
                      new ObjectPolicyResolver.ResolutionResult(
                          new ObjectPolicyResolver.Match[] {
                            new ObjectPolicyResolver.Match(validRowFilter, List.of(object))
                          },
                          List.of(
                              new ObjectPolicyResolver.AssociationError(
                                  brokenCustom,
                                  NameIdentifierUtil.ofTag(METALAKE, "classification"),
                                  "{corrupt",
                                  new IllegalArgumentException("Failed to deserialize")))));
                } else {
                  results.put(object, ObjectPolicyResolver.ResolutionResult.EMPTY);
                }
              }
              return results;
            });
    IcebergReadRestrictionLoader.Result result =
        load(unrelatedErrorDispatcher, TableIdentifier.of("schema", "table"), response(SCHEMA));
    assertTrue(result.etagSeed().isPresent());
  }

  private static PolicyEntity maskPolicy(long id, String name, String expression) {
    return policy(id, name, Policy.BuiltInType.COLUMN_MASK, PolicyContents.columnMask(expression));
  }

  private static PolicyEntity policy(
      long id, String name, Policy.BuiltInType type, PolicyContent content) {
    return PolicyEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(NamespaceUtil.ofPolicy(METALAKE))
        .withPolicyType(type)
        .withComment("")
        .withEnabled(true)
        .withContent(content)
        .withAuditInfo(AuditInfo.EMPTY)
        .build();
  }

  private static IcebergReadRestrictionConverter.BindingContext context(String user) {
    return context(user, Collections.emptyMap());
  }

  private static IcebergReadRestrictionConverter.BindingContext context(
      String user, Map<String, Boolean> memberships) {
    return new IcebergReadRestrictionConverter.BindingContext() {
      @Override
      public String sessionUser() {
        return user;
      }

      @Override
      public Optional<Boolean> groupMembership(String group) {
        return Optional.ofNullable(memberships.get(group));
      }
    };
  }
}

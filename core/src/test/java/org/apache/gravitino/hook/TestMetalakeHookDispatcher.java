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
package org.apache.gravitino.hook;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityFieldLimits;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.Metalake;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AccessControlDispatcher;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.OwnerDispatcher;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.exceptions.UserAlreadyExistsException;
import org.apache.gravitino.metalake.MetalakeDispatcher;
import org.apache.gravitino.utils.PrincipalUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TestMetalakeHookDispatcher {

  private MetalakeHookDispatcher hookDispatcher;
  private MetalakeDispatcher mockDispatcher;
  private OwnerDispatcher mockOwnerDispatcher;
  private AccessControlDispatcher mockAccessControlDispatcher;
  private GravitinoAuthorizer mockAuthorizer;
  // Save the originals before each test and restore them in tearDown so we do not leak null
  // state into the GravitinoEnv singleton across tests.
  private OwnerDispatcher savedOwnerDispatcher;
  private AccessControlDispatcher savedAccessControlDispatcher;
  private GravitinoAuthorizer savedAuthorizer;

  @BeforeEach
  public void setUp() throws IllegalAccessException {
    mockDispatcher = mock(MetalakeDispatcher.class);
    mockOwnerDispatcher = mock(OwnerDispatcher.class);
    mockAccessControlDispatcher = mock(AccessControlDispatcher.class);
    mockAuthorizer = mock(GravitinoAuthorizer.class);
    savedOwnerDispatcher = GravitinoEnv.getInstance().internalOwnerDispatcher();
    savedAccessControlDispatcher = GravitinoEnv.getInstance().internalAccessControlDispatcher();
    savedAuthorizer = GravitinoEnv.getInstance().gravitinoAuthorizer();
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalOwnerDispatcher", mockOwnerDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(),
        "internalAccessControlDispatcher",
        mockAccessControlDispatcher,
        true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "gravitinoAuthorizer", mockAuthorizer, true);
    hookDispatcher = new MetalakeHookDispatcher(mockDispatcher);
  }

  @AfterEach
  public void tearDown() throws IllegalAccessException {
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalOwnerDispatcher", savedOwnerDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(),
        "internalAccessControlDispatcher",
        savedAccessControlDispatcher,
        true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "gravitinoAuthorizer", savedAuthorizer, true);
  }

  @Test
  public void testCreateMetalakeSetsCreatorAsOwnerOfMetalakeAndGeneral() throws Exception {
    NameIdentifier ident = NameIdentifier.of("test_metalake");
    when(mockDispatcher.createMetalake(any(), any(), any())).thenReturn(mock(Metalake.class));

    PrincipalUtils.doAs(
        new UserPrincipal("creator"),
        () -> hookDispatcher.createMetalake(ident, "comment", Collections.emptyMap()));

    verify(mockOwnerDispatcher)
        .setOwner(
            "test_metalake",
            MetadataObjects.of(null, "test_metalake", MetadataObject.Type.METALAKE),
            "creator",
            Owner.Type.USER);
    // The built-in General domain starts with the metalake owner as its owner.
    verify(mockOwnerDispatcher)
        .setOwner(
            "test_metalake",
            MetadataObjects.of(null, Domain.GENERAL, MetadataObject.Type.DOMAIN),
            "creator",
            Owner.Type.USER);
  }

  @Test
  public void testCreateMetalakeSucceedsWhenGeneralOwnerFails() throws Exception {
    NameIdentifier ident = NameIdentifier.of("test_metalake");
    Metalake created = mock(Metalake.class);
    when(mockDispatcher.createMetalake(any(), any(), any())).thenReturn(created);
    MetadataObject general = MetadataObjects.of(null, Domain.GENERAL, MetadataObject.Type.DOMAIN);
    doThrow(new RuntimeException("Set General owner failed"))
        .when(mockOwnerDispatcher)
        .setOwner(eq("test_metalake"), eq(general), any(), any());

    // The metalake and its owner are committed; General is left without an owner.
    Metalake result =
        PrincipalUtils.doAs(
            new UserPrincipal("creator"),
            () -> hookDispatcher.createMetalake(ident, "comment", Collections.emptyMap()));
    Assertions.assertSame(created, result);
    verify(mockOwnerDispatcher)
        .setOwner(
            "test_metalake",
            MetadataObjects.of(null, "test_metalake", MetadataObject.Type.METALAKE),
            "creator",
            Owner.Type.USER);
    verify(mockOwnerDispatcher).setOwner("test_metalake", general, "creator", Owner.Type.USER);
  }

  @Test
  public void testCreateMetalakeThrowsWhenSetOwnerFails() {
    NameIdentifier ident = NameIdentifier.of("test_metalake");
    Metalake mockMetalake = mock(Metalake.class);
    when(mockDispatcher.createMetalake(any(), any(), any())).thenReturn(mockMetalake);

    doThrow(new RuntimeException("Set owner failed"))
        .when(mockOwnerDispatcher)
        .setOwner(any(), any(), any(), any());

    RuntimeException thrown =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> hookDispatcher.createMetalake(ident, "comment", Collections.emptyMap()));
    Assertions.assertEquals("Set owner failed", thrown.getMessage());
    verify(mockDispatcher).createMetalake(any(), any(), any());
  }

  @Test
  public void testCreateMetalakeThrowsWhenUserAlreadyExists() {
    NameIdentifier ident = NameIdentifier.of("test_metalake");
    Metalake mockMetalake = mock(Metalake.class);
    when(mockDispatcher.createMetalake(any(), any(), any())).thenReturn(mockMetalake);

    // With the addUser try-catch removed, UserAlreadyExistsException now propagates to the caller.
    // The caller can treat "already exists" as idempotent if they want; the server no longer
    // silently swallows it.
    doThrow(new UserAlreadyExistsException("User already exists"))
        .when(mockAccessControlDispatcher)
        .addUser(any(), any());

    UserAlreadyExistsException thrown =
        Assertions.assertThrows(
            UserAlreadyExistsException.class,
            () -> hookDispatcher.createMetalake(ident, "comment", Collections.emptyMap()));
    Assertions.assertEquals("User already exists", thrown.getMessage());
    verify(mockAccessControlDispatcher).addUser(any(), any());
    verify(mockOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
  }

  @Test
  public void testCreateMetalakeThrowsWhenAddUserFails() {
    NameIdentifier ident = NameIdentifier.of("test_metalake");
    Metalake mockMetalake = mock(Metalake.class);
    when(mockDispatcher.createMetalake(any(), any(), any())).thenReturn(mockMetalake);

    // addUser failure (e.g. storage I/O) now propagates to the caller; setOwner is unreachable.
    doThrow(new RuntimeException("Add user failed"))
        .when(mockAccessControlDispatcher)
        .addUser(any(), any());

    RuntimeException thrown =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> hookDispatcher.createMetalake(ident, "comment", Collections.emptyMap()));
    Assertions.assertEquals("Add user failed", thrown.getMessage());
    verify(mockAccessControlDispatcher).addUser(any(), any());
    verify(mockOwnerDispatcher, never()).setOwner(any(), any(), any(), any());
  }

  @Test
  public void testDropMetalakeInvalidatesNameIdMappingsEvenWhenNothingDropped() {
    // A concurrent drop on a peer makes this node's drop return false; it must still evict.
    NameIdentifier ident = NameIdentifier.of("test_metalake");
    when(mockDispatcher.dropMetalake(ident, true)).thenReturn(false);
    when(mockDispatcher.dropMetalake(ident)).thenReturn(false);

    Assertions.assertFalse(hookDispatcher.dropMetalake(ident, true));
    Assertions.assertFalse(hookDispatcher.dropMetalake(ident));

    verify(mockAuthorizer, times(2))
        .handleEntityNameIdMappingChange("test_metalake", ident, Entity.EntityType.METALAKE);
  }

  @Test
  public void testDropMetalakeWithoutForceInvalidatesNameIdMappings() {
    NameIdentifier ident = NameIdentifier.of("test_metalake");
    when(mockDispatcher.dropMetalake(ident)).thenReturn(true);

    Assertions.assertTrue(hookDispatcher.dropMetalake(ident));

    verify(mockAuthorizer)
        .handleEntityNameIdMappingChange("test_metalake", ident, Entity.EntityType.METALAKE);
  }

  @Test
  public void testDropMetalakeFailureDoesNotInvalidateNameIdMappings() {
    NameIdentifier ident = NameIdentifier.of("test_metalake");
    doThrow(new RuntimeException("Drop failed")).when(mockDispatcher).dropMetalake(ident, true);

    Assertions.assertThrows(RuntimeException.class, () -> hookDispatcher.dropMetalake(ident, true));

    verify(mockAuthorizer, never()).handleEntityNameIdMappingChange(any(), any(), any());
  }

  @Test
  public void testCreateMetalakeRejectsTooLongCreatorName() throws Exception {
    NameIdentifier ident = NameIdentifier.of("test_metalake");
    String tooLongName = StringUtils.repeat("a", EntityFieldLimits.MAX_NAME_LENGTH + 1);

    IllegalArgumentException thrown =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PrincipalUtils.doAs(
                    new UserPrincipal(tooLongName),
                    () -> hookDispatcher.createMetalake(ident, "comment", Collections.emptyMap())));
    Assertions.assertEquals(
        "The name of the user must not exceed 128 characters", thrown.getMessage());
    // The metalake must not be created when its creator cannot be added as a user.
    verify(mockDispatcher, never()).createMetalake(any(), any(), any());
    verify(mockAccessControlDispatcher, never()).addUser(any(), any());

    String maxLengthName = StringUtils.repeat("a", EntityFieldLimits.MAX_NAME_LENGTH);
    PrincipalUtils.doAs(
        new UserPrincipal(maxLengthName),
        () -> hookDispatcher.createMetalake(ident, "comment", Collections.emptyMap()));
    verify(mockDispatcher).createMetalake(any(), any(), any());
    verify(mockAccessControlDispatcher).addUser("test_metalake", maxLengthName);
  }
}

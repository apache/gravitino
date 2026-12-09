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
package org.apache.gravitino.authorization;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.security.Principal;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TestDomainAccess {

  private static final String METALAKE = "lake";
  private static final Principal USER = new UserPrincipal("alice");
  private static final AuthorizationRequestContext CONTEXT = new AuthorizationRequestContext();

  private GravitinoAuthorizer authorizer;

  @BeforeEach
  public void setUp() {
    // The caller has no grant and owns nothing.
    authorizer = mock(GravitinoAuthorizer.class);
  }

  @Test
  public void testEveryoneCanUseGeneral() {
    List<MetadataObject> general = DomainAccess.scopes(METALAKE, domain(Domain.GENERAL, null));
    Assertions.assertTrue(allowed(general, Privilege.Name.USE_DOMAIN));
    // Managing General still needs a grant or ownership.
    Assertions.assertFalse(allowed(general, Privilege.Name.MANAGE_DOMAIN));
  }

  @Test
  public void testOtherDomainsNeedGrants() {
    Assertions.assertFalse(
        allowed(DomainAccess.scopes(METALAKE, domain("Finance", null)), Privilege.Name.USE_DOMAIN));
    Assertions.assertFalse(
        allowed(
            DomainAccess.scopes(METALAKE, domain("Trading", "Finance")),
            Privilege.Name.USE_DOMAIN));
    // A sub-domain that an earlier release put under General is not readable by everyone: only
    // the last scope decides whether the domain is General.
    Assertions.assertFalse(
        allowed(
            DomainAccess.scopes(METALAKE, domain("LegacySub", Domain.GENERAL)),
            Privilege.Name.USE_DOMAIN));
    // A metalake-only check is not a check on General.
    Assertions.assertFalse(allowed(DomainAccess.scopes(METALAKE, null), Privilege.Name.USE_DOMAIN));
    Assertions.assertFalse(allowed(Collections.emptyList(), Privilege.Name.USE_DOMAIN));
    // Only a domain named General is General; another object type with that name is not.
    Assertions.assertFalse(
        allowed(
            List.of(MetadataObjects.of(null, Domain.GENERAL, MetadataObject.Type.TAG)),
            Privilege.Name.USE_DOMAIN));
  }

  @Test
  public void testUsageDenyOnGeneralApplies() {
    MetadataObject generalScope =
        MetadataObjects.of(null, Domain.GENERAL, MetadataObject.Type.DOMAIN);
    when(authorizer.deny(
            any(), eq(METALAKE), eq(generalScope), eq(Privilege.Name.USE_DOMAIN), any()))
        .thenReturn(true);
    Assertions.assertFalse(
        allowed(
            DomainAccess.scopes(METALAKE, domain(Domain.GENERAL, null)),
            Privilege.Name.USE_DOMAIN));
  }

  @Test
  public void testUsageDenyOnGeneralOverridesManagement() {
    MetadataObject generalScope =
        MetadataObjects.of(null, Domain.GENERAL, MetadataObject.Type.DOMAIN);
    when(authorizer.authorize(
            any(), eq(METALAKE), eq(generalScope), eq(Privilege.Name.MANAGE_DOMAIN), any()))
        .thenReturn(true);
    when(authorizer.deny(
            any(), eq(METALAKE), eq(generalScope), eq(Privilege.Name.USE_DOMAIN), any()))
        .thenReturn(true);
    List<MetadataObject> general = DomainAccess.scopes(METALAKE, domain(Domain.GENERAL, null));
    Assertions.assertTrue(allowed(general, Privilege.Name.MANAGE_DOMAIN));
    Assertions.assertFalse(allowed(general, Privilege.Name.USE_DOMAIN));
  }

  @Test
  public void testUsageDenyOnMetalakeApplies() {
    MetadataObject lake = MetadataObjects.of(null, METALAKE, MetadataObject.Type.METALAKE);
    when(authorizer.deny(any(), eq(METALAKE), eq(lake), eq(Privilege.Name.USE_DOMAIN), any()))
        .thenReturn(true);
    Assertions.assertFalse(
        allowed(
            DomainAccess.scopes(METALAKE, domain(Domain.GENERAL, null)),
            Privilege.Name.USE_DOMAIN));
  }

  @Test
  public void testOwnerBypassesUsageDenyOnGeneral() {
    MetadataObject generalScope =
        MetadataObjects.of(null, Domain.GENERAL, MetadataObject.Type.DOMAIN);
    when(authorizer.deny(any(), any(), any(), any(), any())).thenReturn(true);
    when(authorizer.isOwner(any(), eq(METALAKE), eq(generalScope), any())).thenReturn(true);
    List<MetadataObject> general = DomainAccess.scopes(METALAKE, domain(Domain.GENERAL, null));
    Assertions.assertTrue(allowed(general, Privilege.Name.USE_DOMAIN));
    Assertions.assertTrue(allowed(general, Privilege.Name.MANAGE_DOMAIN));
  }

  private boolean allowed(List<MetadataObject> scopes, Privilege.Name privilege) {
    return DomainAccess.allowed(authorizer, USER, METALAKE, scopes, privilege, CONTEXT);
  }

  private static DomainEntity domain(String name, String parent) {
    return DomainEntity.builder()
        .withId(1L)
        .withName(name)
        .withNamespace(NamespaceUtil.ofDomain(METALAKE))
        .withProperties(Collections.emptyMap())
        .withStatus(Domain.Status.PUBLISHED)
        .withParent(parent)
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }
}

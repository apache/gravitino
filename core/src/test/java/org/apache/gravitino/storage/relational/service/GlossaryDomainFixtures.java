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

package org.apache.gravitino.storage.relational.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.mapper.DomainMetaMapper;
import org.apache.gravitino.storage.relational.session.SqlSessions;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.mockito.AdditionalAnswers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/** Inserts domains for glossary tests without backing tags. */
public final class GlossaryDomainFixtures {
  private GlossaryDomainFixtures() {}

  /**
   * Inserts a domain, attaching it under the parent when one is given.
   *
   * @return The domain ID.
   */
  public static long insertDomain(
      String metalake, String name, Domain.Status status, @Nullable String parent, AuditInfo audit)
      throws Exception {
    DomainEntity domain =
        DomainEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(name)
            .withNamespace(NamespaceUtil.ofDomain(metalake))
            .withStatus(status)
            .withAuditInfo(audit)
            .build();
    DomainMetaService.getInstance().insertDomain(domain, false);
    if (parent != null) {
      DomainRelService.getInstance()
          .insertDomainRel(
              NameIdentifier.of(NamespaceUtil.ofDomain(metalake), name),
              NameIdentifier.of(NamespaceUtil.ofDomain(metalake), parent),
              audit);
    }
    return domain.id();
  }

  /** Moves a domain to a different parent using the real relational write path. */
  public static void moveDomain(String metalake, String name, String parent, AuditInfo audit) {
    try {
      DomainRelService.getInstance()
          .setDomainParentAndGet(
              NameIdentifierUtil.ofDomain(metalake, name),
              NameIdentifierUtil.ofDomain(metalake, parent),
              audit,
              ignored -> {});
    } catch (IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }

  /**
   * Moves a domain immediately before the first attempt to take its shared row lock. H2 uses an
   * exclusive lock for the shared metalake fence, so it runs the move in the existing transaction.
   * Other backends commit the move in a separate transaction.
   */
  public static MockedStatic<SqlSessions> moveBeforeSharedLock(
      long domainId, String backendType, Runnable move) {
    AtomicBoolean moved = new AtomicBoolean();
    return Mockito.mockStatic(
        SqlSessions.class,
        lookup -> {
          Object mapper = lookup.callRealMethod();
          if (!lookup.getMethod().getName().equals("getMapper")
              || lookup.getArgument(0) != DomainMetaMapper.class) {
            return mapper;
          }
          return Mockito.mock(
              DomainMetaMapper.class,
              call -> {
                if (call.getMethod().getName().equals("selectDomainMetaByIdForShare")
                    && call.getArgument(0, Long.class) == domainId
                    && moved.compareAndSet(false, true)) {
                  if ("h2".equalsIgnoreCase(backendType)) {
                    move.run();
                  } else {
                    CompletableFuture.runAsync(move).orTimeout(15, TimeUnit.SECONDS).join();
                  }
                }
                return AdditionalAnswers.delegatesTo(mapper).answer(call);
              });
        });
  }
}

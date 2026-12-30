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

import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.annotation.Evolving;
import org.apache.gravitino.exceptions.BackingTagAlreadyBoundException;
import org.apache.gravitino.exceptions.DomainAlreadyExistsException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchDomainException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.NonEmptyDomainException;
import org.apache.gravitino.exceptions.TagAlreadyExistsException;

/**
 * Interface for the domain operations of a metalake. Operations on a single domain, such as
 * publishing it or managing its sub-domains, are on {@link Domain}.
 *
 * <p>A domain in {@link Domain.Status#DRAFT} status is returned only to the users who can manage
 * it, including through its parent or the metalake (see {@link Domain}). For other users it is
 * omitted from lists, and getting it throws {@link NoSuchDomainException}. A published domain that
 * the caller cannot use is also omitted from lists, but getting it throws {@link
 * ForbiddenException}.
 *
 * <p>The built-in {@link Domain#GENERAL} domain is created published, and every user of the
 * metalake can use it unless {@code USE_DOMAIN} is denied to them and they own neither it nor the
 * metalake. It cannot be renamed, deleted, unpublished or given sub-domains; see {@link
 * Domain#GENERAL} for all of its rules.
 */
@Evolving
public interface DomainOperations {

  /**
   * Lists the names of the domains in the metalake, including sub-domains.
   *
   * @return The names of the domains.
   * @throws NoSuchMetalakeException If the metalake does not exist.
   */
  String[] listDomains() throws NoSuchMetalakeException;

  /**
   * Lists the domains in the metalake with details, including sub-domains.
   *
   * @return The domains.
   * @throws NoSuchMetalakeException If the metalake does not exist.
   */
  Domain[] listDomainsInfo() throws NoSuchMetalakeException;

  /**
   * Gets a domain by its name.
   *
   * @param name The name of the domain.
   * @return The domain.
   * @throws NoSuchDomainException If the domain does not exist, or is a draft that the caller
   *     cannot manage, including a built-in General domain left as a draft by an earlier release.
   * @throws ForbiddenException If the domain is published and the caller cannot use it, such as the
   *     built-in General domain when {@code USE_DOMAIN} is denied to a caller who owns neither it
   *     nor the metalake.
   */
  Domain getDomain(String name) throws NoSuchDomainException, ForbiddenException;

  /**
   * Creates a top-level domain in {@link Domain.Status#DRAFT} status. Use {@link
   * Domain#createSubdomain(String, String, Map, String, boolean)} to create a sub-domain.
   *
   * <p>The backing tag is always given explicitly. With {@code createBackingTag} set, a new tag
   * without values is created with the given name and owned by the caller; otherwise the given
   * existing tag is bound, which must accept an assignment without a value: a tag with an
   * allowed-values list cannot back a domain. An existing tag is never adopted implicitly. A tag
   * backs at most one domain.
   *
   * <p>The domain and a new backing tag are created together: if the creation fails, neither is
   * created, and an existing tag to bind is left unchanged.
   *
   * @param name The name of the domain.
   * @param comment The comment of the domain, or null.
   * @param properties The properties of the domain, or null.
   * @param backingTag The name of the backing tag of the domain: the tag to create, or an existing
   *     tag.
   * @param createBackingTag Whether to create the backing tag as a new tag.
   * @return The created domain.
   * @throws DomainAlreadyExistsException If a domain with the same name already exists.
   * @throws NoSuchTagException If the existing backing tag to bind does not exist.
   * @throws TagAlreadyExistsException If the backing tag to create already exists and backs no
   *     domain.
   * @throws BackingTagAlreadyBoundException If the tag, existing or to create, already backs
   *     another domain.
   * @throws ForbiddenException If the caller does not own the existing backing tag or the metalake,
   *     or may not create tags.
   * @throws IllegalArgumentException If the backing tag is null or blank, or the existing backing
   *     tag has an allowed-values list.
   */
  Domain createDomain(
      String name,
      @Nullable String comment,
      @Nullable Map<String, String> properties,
      String backingTag,
      boolean createBackingTag)
      throws DomainAlreadyExistsException,
          NoSuchTagException,
          TagAlreadyExistsException,
          BackingTagAlreadyBoundException,
          ForbiddenException,
          IllegalArgumentException;

  /**
   * Alters a domain. Renaming a domain does not rename its backing tag.
   *
   * @param name The name of the domain.
   * @param changes The changes to apply to the domain.
   * @return The altered domain.
   * @throws NoSuchDomainException If the domain does not exist or is not visible to the caller.
   * @throws DomainAlreadyExistsException If the domain is renamed and a domain with the new name
   *     already exists.
   * @throws IllegalArgumentException If the changes cannot be applied to the domain, for example
   *     renaming the built-in General domain.
   */
  Domain alterDomain(String name, DomainChange... changes)
      throws NoSuchDomainException, DomainAlreadyExistsException, IllegalArgumentException;

  /**
   * Deletes a draft domain. The backing tag and the tags on the member objects are kept. A
   * published domain must be unpublished first. The status is checked before the sub-domains, so
   * deleting a published domain with sub-domains throws {@link IllegalArgumentException}.
   *
   * @param name The name of the domain.
   * @return True if the domain is deleted, false if it does not exist or is a draft hidden from the
   *     caller. A hidden draft is not deleted, so false does not mean the domain is absent.
   * @throws IllegalArgumentException If the domain is published or is the built-in General domain.
   * @throws NonEmptyDomainException If the draft has sub-domains, glossary terms or Knowledge Base
   *     Articles.
   */
  boolean deleteDomain(String name) throws IllegalArgumentException, NonEmptyDomainException;
}

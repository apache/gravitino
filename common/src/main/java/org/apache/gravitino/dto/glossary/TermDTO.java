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
package org.apache.gravitino.dto.glossary;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import com.google.common.collect.ImmutableList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import lombok.Getter;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.authorization.OwnerDTO;
import org.apache.gravitino.glossary.GlossaryTerm;

/** A glossary definition with its visible memberships and direct relation names. */
@Getter
public class TermDTO {
  private final String name;
  private final @Nullable String definition;
  private final String[] synonyms;

  @JsonSerialize(using = ToStringSerializer.class)
  private final GlossaryTerm.Status status;

  private final String[] domains;
  private final String[] broader;
  private final String[] narrower;
  private final String[] related;

  @JsonInclude(JsonInclude.Include.NON_NULL)
  private final @Nullable String[] contains;

  @JsonInclude(JsonInclude.Include.NON_NULL)
  private final @Nullable String replacedBy;

  private final TermLinkDTO[] links;
  private final @Nullable OwnerDTO owner;
  private final @Nullable String sourceRef;
  private final Map<String, String> properties;
  private final long version;
  private final String revisionToken;
  private final AuditDTO audit;

  @JsonInclude(JsonInclude.Include.NON_NULL)
  private final @Nullable TermPublicationDTO publication;

  @JsonInclude(JsonInclude.Include.NON_NULL)
  private final @Nullable List<TermMatchDTO> matchedBy;

  @JsonInclude(JsonInclude.Include.NON_NULL)
  private final @Nullable List<TermBindingDTO> bindings;

  @JsonInclude(JsonInclude.Include.NON_NULL)
  private final @Nullable Boolean bindingsTruncated;

  /**
   * Creates a snapshot from one glossary revision.
   *
   * @param name The term name.
   * @param definition The optional definition.
   * @param synonyms The term synonyms.
   * @param status The term status.
   * @param domains The visible domain memberships.
   * @param broader The visible direct broader term names.
   * @param narrower The visible direct narrower term names.
   * @param related The visible direct related term names.
   * @param links The documentation links.
   * @param owner The optional owner.
   * @param sourceRef The optional source reference.
   * @param properties The term properties.
   * @param version The numeric revision version.
   * @param revisionToken The opaque identity and revision token.
   * @param audit The audit metadata.
   */
  public TermDTO(
      String name,
      @Nullable String definition,
      String[] synonyms,
      GlossaryTerm.Status status,
      String[] domains,
      String[] broader,
      String[] narrower,
      String[] related,
      TermLinkDTO[] links,
      @Nullable OwnerDTO owner,
      @Nullable String sourceRef,
      Map<String, String> properties,
      long version,
      String revisionToken,
      AuditDTO audit) {
    this(
        name,
        definition,
        synonyms,
        status,
        domains,
        broader,
        narrower,
        related,
        links,
        owner,
        sourceRef,
        properties,
        version,
        revisionToken,
        audit,
        null,
        null,
        null);
  }

  /**
   * Creates a snapshot from one glossary revision.
   *
   * @param name The term name.
   * @param definition The optional definition.
   * @param synonyms The term synonyms.
   * @param status The term status.
   * @param domains The visible domain memberships.
   * @param broader The visible direct broader term names.
   * @param narrower The visible direct narrower term names.
   * @param related The visible direct related term names.
   * @param links The documentation links.
   * @param owner The optional owner.
   * @param sourceRef The optional source reference.
   * @param properties The term properties.
   * @param version The numeric revision version.
   * @param revisionToken The opaque identity and revision token.
   * @param audit The audit metadata.
   * @param matchedBy The matched words, or null outside a lookup.
   * @param bindings The visible binding preview, or null when omitted.
   * @param bindingsTruncated Whether the preview omits further visible bindings, or null when
   *     omitted.
   */
  public TermDTO(
      String name,
      @Nullable String definition,
      String[] synonyms,
      GlossaryTerm.Status status,
      String[] domains,
      String[] broader,
      String[] narrower,
      String[] related,
      TermLinkDTO[] links,
      @Nullable OwnerDTO owner,
      @Nullable String sourceRef,
      Map<String, String> properties,
      long version,
      String revisionToken,
      AuditDTO audit,
      @Nullable List<TermMatchDTO> matchedBy,
      @Nullable List<TermBindingDTO> bindings,
      @Nullable Boolean bindingsTruncated) {
    this(
        name,
        definition,
        synonyms,
        status,
        domains,
        broader,
        narrower,
        related,
        links,
        owner,
        sourceRef,
        properties,
        version,
        revisionToken,
        audit,
        matchedBy,
        bindings,
        bindingsTruncated,
        null);
  }

  /**
   * Creates a snapshot from one glossary revision.
   *
   * @param name The term name.
   * @param definition The optional definition.
   * @param synonyms The term synonyms.
   * @param status The term status.
   * @param domains The visible domain memberships.
   * @param broader The visible direct broader term names.
   * @param narrower The visible direct narrower term names.
   * @param related The visible direct related term names.
   * @param links The documentation links.
   * @param owner The optional owner.
   * @param sourceRef The optional source reference.
   * @param properties The term properties.
   * @param version The numeric revision version.
   * @param revisionToken The opaque identity and revision token.
   * @param audit The audit metadata.
   * @param matchedBy The matched words, or null outside a lookup.
   * @param bindings The visible binding preview, or null when omitted.
   * @param bindingsTruncated Whether the preview omits further visible bindings, or null when
   *     omitted.
   * @param publication The exact business version on a write, or null on an ordinary read.
   */
  public TermDTO(
      String name,
      @Nullable String definition,
      String[] synonyms,
      GlossaryTerm.Status status,
      String[] domains,
      String[] broader,
      String[] narrower,
      String[] related,
      TermLinkDTO[] links,
      @Nullable OwnerDTO owner,
      @Nullable String sourceRef,
      Map<String, String> properties,
      long version,
      String revisionToken,
      AuditDTO audit,
      @Nullable List<TermMatchDTO> matchedBy,
      @Nullable List<TermBindingDTO> bindings,
      @Nullable Boolean bindingsTruncated,
      @Nullable TermPublicationDTO publication) {
    this(
        name,
        definition,
        synonyms,
        status,
        domains,
        broader,
        narrower,
        related,
        links,
        owner,
        sourceRef,
        properties,
        version,
        revisionToken,
        audit,
        matchedBy,
        bindings,
        bindingsTruncated,
        publication,
        null,
        null);
  }

  /**
   * Creates a term projection including any directional relationships captured by a historical
   * version.
   *
   * @param name The term name.
   * @param definition The optional definition.
   * @param synonyms The term synonyms.
   * @param status The term status.
   * @param domains The visible domain memberships.
   * @param broader The visible direct broader term names.
   * @param narrower The visible direct narrower term names.
   * @param related The visible direct related term names.
   * @param links The documentation links.
   * @param owner The optional owner.
   * @param sourceRef The optional source reference.
   * @param properties The term properties.
   * @param version The numeric revision version.
   * @param revisionToken The opaque identity and revision token.
   * @param audit The audit metadata.
   * @param matchedBy The matched words, or null outside a lookup.
   * @param bindings The visible binding preview, or null when omitted.
   * @param bindingsTruncated Whether the preview omits further visible bindings, or null when
   *     omitted.
   * @param publication The publication metadata for the returned business version, or null when
   *     omitted.
   * @param contains The names of visible terms contained by this term, or null when omitted.
   * @param replacedBy The name of the visible successor, or null if none is included.
   */
  @JsonCreator
  public TermDTO(
      @JsonProperty("name") String name,
      @JsonProperty("definition") @Nullable String definition,
      @JsonProperty("synonyms") String[] synonyms,
      @JsonProperty("status") GlossaryTerm.Status status,
      @JsonProperty("domains") String[] domains,
      @JsonProperty("broader") String[] broader,
      @JsonProperty("narrower") String[] narrower,
      @JsonProperty("related") String[] related,
      @JsonProperty("links") TermLinkDTO[] links,
      @JsonProperty("owner") @Nullable OwnerDTO owner,
      @JsonProperty("sourceRef") @Nullable String sourceRef,
      @JsonProperty("properties") Map<String, String> properties,
      @JsonProperty("version") long version,
      @JsonProperty("revisionToken") String revisionToken,
      @JsonProperty("audit") AuditDTO audit,
      @JsonProperty("matchedBy") @Nullable List<TermMatchDTO> matchedBy,
      @JsonProperty("bindings") @Nullable List<TermBindingDTO> bindings,
      @JsonProperty("bindingsTruncated") @Nullable Boolean bindingsTruncated,
      @JsonProperty("publication") @Nullable TermPublicationDTO publication,
      @JsonProperty("contains") @Nullable String[] contains,
      @JsonProperty("replacedBy") @Nullable String replacedBy) {
    this.contains = cloneArray(contains);
    this.replacedBy = replacedBy;
    this.name = name;
    this.definition = definition;
    this.synonyms = cloneArray(synonyms);
    this.status = status;
    this.domains = cloneArray(domains);
    this.broader = cloneArray(broader);
    this.narrower = cloneArray(narrower);
    this.related = cloneArray(related);
    this.links = cloneArray(links);
    this.owner = owner;
    this.sourceRef = sourceRef;
    this.properties =
        properties == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(properties));
    this.version = version;
    this.revisionToken = revisionToken;
    this.audit = audit;
    this.publication = publication;
    this.matchedBy = matchedBy == null ? null : ImmutableList.copyOf(matchedBy);
    this.bindings = bindings == null ? null : ImmutableList.copyOf(bindings);
    this.bindingsTruncated = bindingsTruncated;
  }

  /**
   * @return A defensive copy of the synonyms array, or null if absent.
   */
  public String[] getSynonyms() {
    return cloneArray(synonyms);
  }

  /**
   * @return A defensive copy of the domains array, or null if absent.
   */
  public String[] getDomains() {
    return cloneArray(domains);
  }

  /**
   * @return A defensive copy of the broader terms array, or null if absent.
   */
  public String[] getBroader() {
    return cloneArray(broader);
  }

  /**
   * @return A defensive copy of the narrower terms array, or null if absent.
   */
  public String[] getNarrower() {
    return cloneArray(narrower);
  }

  /**
   * @return A defensive copy of the related terms array, or null if absent.
   */
  public String[] getRelated() {
    return cloneArray(related);
  }

  /**
   * @return A defensive copy of the documentation links array, or null if absent.
   */
  public TermLinkDTO[] getLinks() {
    return cloneArray(links);
  }

  /**
   * @return A defensive copy of the contained term names, or null when omitted.
   */
  public @Nullable String[] getContains() {
    return cloneArray(contains);
  }

  private static <T> T[] cloneArray(@Nullable T[] values) {
    return values == null ? null : values.clone();
  }
}

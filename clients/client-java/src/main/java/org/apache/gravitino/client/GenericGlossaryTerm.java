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
package org.apache.gravitino.client;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Audit;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.dto.glossary.TermBindingDTO;
import org.apache.gravitino.dto.glossary.TermDTO;
import org.apache.gravitino.dto.glossary.TermLinkDTO;
import org.apache.gravitino.dto.glossary.TermMatchDTO;
import org.apache.gravitino.dto.glossary.TermPublicationDTO;
import org.apache.gravitino.dto.responses.TermBindingListResponse;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.glossary.TermBinding;
import org.apache.gravitino.glossary.TermLink;
import org.apache.gravitino.glossary.TermMatch;
import org.apache.gravitino.glossary.TermPublication;

/** Client-side {@link GlossaryTerm} snapshot backed by the Gravitino REST API. */
class GenericGlossaryTerm implements GlossaryTerm {
  private final TermDTO termDTO;
  private final RESTClient restClient;
  private final String metalake;

  GenericGlossaryTerm(TermDTO termDTO, RESTClient restClient, String metalake) {
    this.termDTO = Preconditions.checkNotNull(termDTO, "termDTO must not be null");
    this.restClient = Preconditions.checkNotNull(restClient, "restClient must not be null");
    Preconditions.checkArgument(StringUtils.isNotBlank(metalake), "metalake must not be blank");
    this.metalake = metalake;
  }

  /** {@inheritDoc} */
  @Nullable
  @Override
  public TermPublication publication() {
    TermPublicationDTO publication = termDTO.getPublication();
    return publication == null
        ? null
        : new TermPublication(
            publication.getTermId(),
            publication.getRevisionId(),
            publication.getState(),
            publication.getPublishedRevisionId(),
            publication.getCandidateRevisionId());
  }

  /** {@inheritDoc} */
  @Override
  public String name() {
    return termDTO.getName();
  }

  /** {@inheritDoc} */
  @Nullable
  @Override
  public String definition() {
    return termDTO.getDefinition();
  }

  /** {@inheritDoc} */
  @Override
  public String[] synonyms() {
    return nonNullArray(termDTO.getSynonyms());
  }

  /** {@inheritDoc} */
  @Override
  public Status status() {
    return termDTO.getStatus();
  }

  /** {@inheritDoc} */
  @Override
  public String[] domains() {
    return nonNullArray(termDTO.getDomains());
  }

  /** {@inheritDoc} */
  @Override
  public String[] broader() {
    return nonNullArray(termDTO.getBroader());
  }

  /** {@inheritDoc} */
  @Override
  public String[] narrower() {
    return nonNullArray(termDTO.getNarrower());
  }

  /** {@inheritDoc} */
  @Override
  public String[] related() {
    return nonNullArray(termDTO.getRelated());
  }

  /** {@inheritDoc} */
  @Override
  public String[] contains() {
    return nonNullArray(termDTO.getContains());
  }

  /** {@inheritDoc} */
  @Override
  public Optional<String> replacedBy() {
    return Optional.ofNullable(termDTO.getReplacedBy());
  }

  /** {@inheritDoc} */
  @Override
  public TermLink[] links() {
    TermLinkDTO[] links = termDTO.getLinks();
    if (links == null) {
      return new TermLink[0];
    }
    return Arrays.stream(links)
        .map(
            link -> {
              Preconditions.checkArgument(link != null, "Link must not be null");
              return link.toLink();
            })
        .toArray(TermLink[]::new);
  }

  /** {@inheritDoc} */
  @Override
  public Optional<String> sourceRef() {
    return Optional.ofNullable(termDTO.getSourceRef());
  }

  /** {@inheritDoc} */
  @Override
  public Map<String, String> properties() {
    Map<String, String> properties = termDTO.getProperties();
    return properties == null ? Collections.emptyMap() : properties;
  }

  /** {@inheritDoc} */
  @Override
  public long version() {
    return termDTO.getVersion();
  }

  /** {@inheritDoc} */
  @Override
  public String revisionToken() {
    return termDTO.getRevisionToken();
  }

  /** {@inheritDoc} */
  @Override
  public TermMatch[] matchedBy() {
    List<TermMatchDTO> matched = termDTO.getMatchedBy();
    if (matched == null) {
      return new TermMatch[0];
    }
    return matched.stream()
        .map(
            m -> {
              Preconditions.checkArgument(m != null, "Match must not be null");
              return TermMatch.of(m.getWord(), m.getField());
            })
        .toArray(TermMatch[]::new);
  }

  /** {@inheritDoc} */
  @Override
  public boolean bindingsIncluded() {
    return termDTO.getBindings() != null;
  }

  /** {@inheritDoc} */
  @Override
  public TermBinding[] bindings() {
    List<TermBindingDTO> bindings = termDTO.getBindings();
    if (bindings == null) {
      return new TermBinding[0];
    }
    return bindings.stream().map(GenericGlossaryTerm::toTermBinding).toArray(TermBinding[]::new);
  }

  /** {@inheritDoc} */
  @Override
  public boolean bindingsTruncated() {
    return bindingsIncluded() && Boolean.TRUE.equals(termDTO.getBindingsTruncated());
  }

  /** {@inheritDoc} */
  @Override
  public TermBinding[] listBindings(@Nullable TermBinding.Kind kind) throws NoSuchTermException {
    Map<String, String> params =
        kind == null ? Collections.emptyMap() : ImmutableMap.of("kind", kind.name());
    TermBindingListResponse response =
        restClient.get(
            GlossaryClientOperations.termPath(metalake, name()) + "/objects",
            params,
            TermBindingListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return Arrays.stream(response.getBindings())
        .map(GenericGlossaryTerm::toTermBinding)
        .toArray(TermBinding[]::new);
  }

  /** {@inheritDoc} */
  @Override
  public Audit auditInfo() {
    return termDTO.getAudit();
  }

  /** {@inheritDoc} */
  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof GenericGlossaryTerm)) {
      return false;
    }
    GenericGlossaryTerm that = (GenericGlossaryTerm) other;
    return metalake.equals(that.metalake)
        && Objects.equals(name(), that.name())
        && Objects.equals(definition(), that.definition())
        && Arrays.equals(synonyms(), that.synonyms())
        && status() == that.status()
        && Arrays.equals(domains(), that.domains())
        && Arrays.equals(broader(), that.broader())
        && Arrays.equals(narrower(), that.narrower())
        && Arrays.equals(related(), that.related())
        && Arrays.equals(contains(), that.contains())
        && Objects.equals(replacedBy(), that.replacedBy())
        && Arrays.equals(links(), that.links())
        && Objects.equals(sourceRef(), that.sourceRef())
        && properties().equals(that.properties())
        && version() == that.version()
        && Objects.equals(revisionToken(), that.revisionToken())
        && Objects.equals(auditInfo(), that.auditInfo())
        && Objects.equals(publication(), that.publication())
        && Arrays.equals(matchedBy(), that.matchedBy())
        && bindingsIncluded() == that.bindingsIncluded()
        && Arrays.equals(bindings(), that.bindings())
        && bindingsTruncated() == that.bindingsTruncated();
  }

  /** {@inheritDoc} */
  @Override
  public int hashCode() {
    return Objects.hash(
        metalake,
        name(),
        definition(),
        Arrays.hashCode(synonyms()),
        status(),
        Arrays.hashCode(domains()),
        Arrays.hashCode(broader()),
        Arrays.hashCode(narrower()),
        Arrays.hashCode(related()),
        Arrays.hashCode(contains()),
        replacedBy(),
        Arrays.hashCode(links()),
        sourceRef(),
        properties(),
        version(),
        revisionToken(),
        auditInfo(),
        publication(),
        Arrays.hashCode(matchedBy()),
        bindingsIncluded(),
        Arrays.hashCode(bindings()),
        bindingsTruncated());
  }

  /** {@inheritDoc} */
  @Override
  public String toString() {
    return "GenericGlossaryTerm{"
        + "metalake='"
        + metalake
        + '\''
        + ", name='"
        + name()
        + '\''
        + ", status="
        + status()
        + ", version="
        + version()
        + ", revisionToken='"
        + revisionToken()
        + '\''
        + '}';
  }

  private static String[] nonNullArray(@Nullable String[] values) {
    return values == null ? new String[0] : values;
  }

  private static TermBinding toTermBinding(TermBindingDTO dto) {
    Preconditions.checkArgument(dto != null, "Binding must not be null");
    dto.validate();
    MetadataObject target =
        MetadataObjects.parse(dto.getObject().fullName(), dto.getObject().type());
    if (dto.getKind() == TermBinding.Kind.USED_BY) {
      return TermBinding.usedBy(target, dto.getMetric());
    }
    return dto.getViewColumn() != null
        ? TermBinding.implementedByViewColumn(target, dto.getViewColumn())
        : TermBinding.implementedBy(target);
  }
}

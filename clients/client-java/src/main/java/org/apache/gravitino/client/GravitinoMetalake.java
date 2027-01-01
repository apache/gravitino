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

import static org.apache.gravitino.dto.util.DTOConverters.toDTO;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.CatalogChange;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.SupportsCatalogs;
import org.apache.gravitino.authorization.Group;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.Role;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SupportsRoles;
import org.apache.gravitino.authorization.User;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.domain.DomainChange;
import org.apache.gravitino.domain.DomainOperations;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.MetalakeDTO;
import org.apache.gravitino.dto.authorization.OwnerDTO;
import org.apache.gravitino.dto.authorization.SecurableObjectDTO;
import org.apache.gravitino.dto.policy.PolicyAssociationSelectorDTO;
import org.apache.gravitino.dto.requests.CatalogCreateRequest;
import org.apache.gravitino.dto.requests.CatalogSetRequest;
import org.apache.gravitino.dto.requests.CatalogUpdateRequest;
import org.apache.gravitino.dto.requests.CatalogUpdatesRequest;
import org.apache.gravitino.dto.requests.DomainCreateRequest;
import org.apache.gravitino.dto.requests.DomainUpdatesRequest;
import org.apache.gravitino.dto.requests.GroupAddRequest;
import org.apache.gravitino.dto.requests.JobRunRequest;
import org.apache.gravitino.dto.requests.JobTemplateRegisterRequest;
import org.apache.gravitino.dto.requests.JobTemplateUpdateRequest;
import org.apache.gravitino.dto.requests.JobTemplateUpdatesRequest;
import org.apache.gravitino.dto.requests.OwnerSetRequest;
import org.apache.gravitino.dto.requests.PolicyCreateRequest;
import org.apache.gravitino.dto.requests.PolicySetRequest;
import org.apache.gravitino.dto.requests.PolicyTagAddRequest;
import org.apache.gravitino.dto.requests.PolicyUpdateRequest;
import org.apache.gravitino.dto.requests.PolicyUpdatesRequest;
import org.apache.gravitino.dto.requests.PrivilegeGrantRequest;
import org.apache.gravitino.dto.requests.PrivilegeRevokeRequest;
import org.apache.gravitino.dto.requests.RoleCreateRequest;
import org.apache.gravitino.dto.requests.RoleGrantRequest;
import org.apache.gravitino.dto.requests.RoleRevokeRequest;
import org.apache.gravitino.dto.requests.TagCreateRequest;
import org.apache.gravitino.dto.requests.TagUpdateRequest;
import org.apache.gravitino.dto.requests.TagUpdatesRequest;
import org.apache.gravitino.dto.requests.UserAddRequest;
import org.apache.gravitino.dto.responses.BaseResponse;
import org.apache.gravitino.dto.responses.CatalogListResponse;
import org.apache.gravitino.dto.responses.CatalogResponse;
import org.apache.gravitino.dto.responses.DomainListResponse;
import org.apache.gravitino.dto.responses.DomainResponse;
import org.apache.gravitino.dto.responses.DropResponse;
import org.apache.gravitino.dto.responses.EntityListResponse;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.dto.responses.GroupListResponse;
import org.apache.gravitino.dto.responses.GroupResponse;
import org.apache.gravitino.dto.responses.JobListResponse;
import org.apache.gravitino.dto.responses.JobResponse;
import org.apache.gravitino.dto.responses.JobTemplateListResponse;
import org.apache.gravitino.dto.responses.JobTemplateResponse;
import org.apache.gravitino.dto.responses.NameListResponse;
import org.apache.gravitino.dto.responses.OwnerResponse;
import org.apache.gravitino.dto.responses.PolicyForTagAssociationListResponse;
import org.apache.gravitino.dto.responses.PolicyListResponse;
import org.apache.gravitino.dto.responses.PolicyResponse;
import org.apache.gravitino.dto.responses.PolicyTagAssociationResponse;
import org.apache.gravitino.dto.responses.RemoveResponse;
import org.apache.gravitino.dto.responses.RoleResponse;
import org.apache.gravitino.dto.responses.SetResponse;
import org.apache.gravitino.dto.responses.TagForPolicyAssociationListResponse;
import org.apache.gravitino.dto.responses.TagListResponse;
import org.apache.gravitino.dto.responses.TagResponse;
import org.apache.gravitino.dto.responses.UserListResponse;
import org.apache.gravitino.dto.responses.UserResponse;
import org.apache.gravitino.dto.secret.SecretBindingDTO;
import org.apache.gravitino.dto.secret.SecretReferenceDTO;
import org.apache.gravitino.exceptions.CatalogAlreadyExistsException;
import org.apache.gravitino.exceptions.CatalogInUseException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.GroupAlreadyExistsException;
import org.apache.gravitino.exceptions.IllegalMetadataObjectException;
import org.apache.gravitino.exceptions.IllegalPrivilegeException;
import org.apache.gravitino.exceptions.IllegalRoleException;
import org.apache.gravitino.exceptions.InUseException;
import org.apache.gravitino.exceptions.JobTemplateAlreadyExistsException;
import org.apache.gravitino.exceptions.LookupTooBroadException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchGroupException;
import org.apache.gravitino.exceptions.NoSuchJobException;
import org.apache.gravitino.exceptions.NoSuchJobTemplateException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchPolicyException;
import org.apache.gravitino.exceptions.NoSuchRoleException;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.exceptions.NoSuchUserException;
import org.apache.gravitino.exceptions.NonEmptyEntityException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.PolicyAlreadyExistsException;
import org.apache.gravitino.exceptions.RoleAlreadyExistsException;
import org.apache.gravitino.exceptions.TagAlreadyExistsException;
import org.apache.gravitino.exceptions.TermAlreadyExistsException;
import org.apache.gravitino.exceptions.TermVersionConflictException;
import org.apache.gravitino.exceptions.UserAlreadyExistsException;
import org.apache.gravitino.glossary.GlossaryOperations;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.glossary.TermChange;
import org.apache.gravitino.glossary.TermSpec;
import org.apache.gravitino.job.JobHandle;
import org.apache.gravitino.job.JobTemplate;
import org.apache.gravitino.job.JobTemplateChange;
import org.apache.gravitino.job.SupportsJobs;
import org.apache.gravitino.kb.KnowledgeBaseArticleOperations;
import org.apache.gravitino.ontology.Ontology;
import org.apache.gravitino.ontology.OntologyChange;
import org.apache.gravitino.ontology.OntologyDefinition;
import org.apache.gravitino.ontology.SupportsOntologies;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyAssociationSelector;
import org.apache.gravitino.policy.PolicyChange;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyOperations;
import org.apache.gravitino.policy.PolicyTagAssociation;
import org.apache.gravitino.rest.RESTUtils;
import org.apache.gravitino.secret.SecretBinding;
import org.apache.gravitino.secret.SecretReference;
import org.apache.gravitino.secret.SupportsSecrets;
import org.apache.gravitino.semantic.OssieDocument;
import org.apache.gravitino.semantic.OssieFormat;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagChange;
import org.apache.gravitino.tag.TagOperations;
import org.apache.gravitino.tag.TagValueConstraint;

/**
 * Apache Gravitino Metalake is the top-level metadata repository for users. It contains a list of
 * catalogs as sub-level metadata collections. With {@link GravitinoMetalake}, users can list,
 * create, load, alter and drop a catalog with specified identifier.
 */
public class GravitinoMetalake extends MetalakeDTO
    implements SupportsCatalogs,
        TagOperations,
        DomainOperations,
        SupportsRoles,
        SupportsJobs,
        PolicyOperations,
        SupportsSecrets,
        SupportsOntologies,
        GlossaryOperations {
  private static final String API_METALAKES_CATALOGS_PATH = "api/metalakes/%s/catalogs/%s";
  private static final String API_PERMISSION_PATH = "api/metalakes/%s/permissions/%s";
  private static final String API_METALAKES_USERS_PATH = "api/metalakes/%s/users/%s";
  private static final String API_METALAKES_GROUPS_PATH = "api/metalakes/%s/groups/%s";
  private static final String API_METALAKES_ROLES_PATH = "api/metalakes/%s/roles/%s";
  private static final String API_METALAKES_OWNERS_PATH = "api/metalakes/%s/owners/%s";
  private static final String API_METALAKES_DOMAINS_PATH = "api/metalakes/%s/domains";
  private static final String API_METALAKES_TAGS_PATH = "api/metalakes/%s/tags";
  private static final String API_METALAKES_JOB_TEMPLATES_PATH = "api/metalakes/%s/jobs/templates";
  private static final String API_METALAKES_JOB_PATH = "api/metalakes/%s/jobs/runs";
  private static final String API_METALAKES_POLICIES_PATH = "api/metalakes/%s/policies";
  private static final String BLANK_PLACEHOLDER = "";

  private final RESTClient restClient;
  private final SupportsOntologies ontologyOperations;
  private final GlossaryOperations glossaryOperations;
  private final KnowledgeBaseArticleOperations articleOperations;
  private final MetadataObjectRoleOperations metadataObjectRoleOperations;
  private final MetadataObjectSecretOperations metadataObjectSecretOperations;

  GravitinoMetalake(
      String name,
      String comment,
      Map<String, String> properties,
      AuditDTO auditDTO,
      @Nullable OwnerDTO owner,
      RESTClient restClient) {
    super(name, comment, properties, auditDTO, owner);
    this.restClient = restClient;
    this.ontologyOperations = new OntologyClientOperations(restClient, name);
    this.glossaryOperations = new GlossaryClientOperations(restClient, name);
    this.articleOperations = new ArticleOperations(name, restClient);
    MetadataObject metalakeObject = MetadataObjects.of(null, name, MetadataObject.Type.METALAKE);
    this.metadataObjectRoleOperations =
        new MetadataObjectRoleOperations(name, metalakeObject, restClient);
    this.metadataObjectSecretOperations =
        new MetadataObjectSecretOperations(name, metalakeObject, restClient);
  }

  /** {@inheritDoc} */
  @Override
  public String[] listOntologies() {
    return ontologyOperations.listOntologies();
  }

  /** {@inheritDoc} */
  @Override
  public Ontology loadOntology(String name) {
    return ontologyOperations.loadOntology(name);
  }

  /** {@inheritDoc} */
  @Override
  public Ontology createOntology(
      String name,
      @Nullable String comment,
      OntologyDefinition definition,
      Map<String, String> properties) {
    return ontologyOperations.createOntology(name, comment, definition, properties);
  }

  /** {@inheritDoc} */
  @Override
  public Ontology importOntology(OssieDocument document) {
    return ontologyOperations.importOntology(document);
  }

  /** {@inheritDoc} */
  @Override
  public OssieDocument exportOntology(String name, OssieFormat format) {
    return ontologyOperations.exportOntology(name, format);
  }

  /** {@inheritDoc} */
  @Override
  public Ontology alterOntology(String name, OntologyChange... changes) {
    return ontologyOperations.alterOntology(name, changes);
  }

  /** {@inheritDoc} */
  @Override
  public boolean dropOntology(String name) {
    return ontologyOperations.dropOntology(name);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm[] listTermRelations(
      String name, RelationDirection direction, @Nullable GlossaryTerm.Status status) {
    return glossaryOperations.listTermRelations(name, direction, status);
  }

  /** {@inheritDoc} */
  @Override
  public String[] listTerms() throws NoSuchMetalakeException {
    return glossaryOperations.listTerms();
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm[] listTermsInfo() throws NoSuchMetalakeException {
    return glossaryOperations.listTermsInfo();
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm getTerm(String name) throws NoSuchTermException {
    return glossaryOperations.getTerm(name);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm createTerm(TermSpec spec)
      throws TermAlreadyExistsException,
          NoSuchTermException,
          NotFoundException,
          ForbiddenException,
          IllegalArgumentException {
    return glossaryOperations.createTerm(spec);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm alterTerm(String name, TermChange... changes)
      throws NoSuchTermException,
          TermAlreadyExistsException,
          NotFoundException,
          ForbiddenException,
          IllegalArgumentException {
    return glossaryOperations.alterTerm(name, changes);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm alterTerm(String name, String expectedRevision, TermChange... changes)
      throws NoSuchTermException,
          TermAlreadyExistsException,
          NotFoundException,
          ForbiddenException,
          IllegalArgumentException,
          TermVersionConflictException {
    return glossaryOperations.alterTerm(name, expectedRevision, changes);
  }

  /** {@inheritDoc} */
  @Override
  public boolean dropTerm(String name) throws ForbiddenException {
    return glossaryOperations.dropTerm(name);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm[] matchTerms(String[] words, @Nullable String domain)
      throws NotFoundException, IllegalArgumentException, LookupTooBroadException {
    return glossaryOperations.matchTerms(words, domain);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm[] matchTerms(String[] words, @Nullable String domain, boolean includeBindings)
      throws NotFoundException, IllegalArgumentException, LookupTooBroadException {
    return glossaryOperations.matchTerms(words, domain, includeBindings);
  }

  /** {@inheritDoc} */
  @Override
  public long[] listTermRevisions(String name, @Nullable Long beforeRevisionId, int limit) {
    return glossaryOperations.listTermRevisions(name, beforeRevisionId, limit);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm getTermRevision(String name, long revisionId) {
    return glossaryOperations.getTermRevision(name, revisionId);
  }

  /** {@inheritDoc} */
  @Override
  public NameIdentifier[] listOntologyMappings(String name) {
    return ontologyOperations.listOntologyMappings(name);
  }

  /** {@inheritDoc} */
  @Override
  public KnowledgeBaseArticleOperations articleOperations() {
    return articleOperations;
  }

  /**
   * List all the catalogs under this metalake.
   *
   * @return A list of the catalog names under the current metalake.
   * @throws NoSuchMetalakeException If the metalake does not exist.
   */
  @Override
  public String[] listCatalogs() throws NoSuchMetalakeException {

    EntityListResponse resp =
        restClient.get(
            String.format("api/metalakes/%s/catalogs", RESTUtils.encodeString(this.name())),
            EntityListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());
    resp.validate();

    return Arrays.stream(resp.identifiers()).map(NameIdentifier::name).toArray(String[]::new);
  }

  /**
   * List all the catalogs with their information under this metalake.
   *
   * @return A list of {@link Catalog} under the specified namespace.
   * @throws NoSuchMetalakeException if the metalake with specified namespace does not exist.
   */
  @Override
  public Catalog[] listCatalogsInfo() throws NoSuchMetalakeException {
    Map<String, String> params = new HashMap<>();
    params.put("details", "true");
    return listCatalogsInfo(params);
  }

  /** {@inheritDoc} */
  @Override
  public Catalog[] listCatalogsInfo(boolean includeProperties) throws NoSuchMetalakeException {
    Map<String, String> params = new HashMap<>();
    params.put("details", "true");
    params.put("includeProperties", Boolean.toString(includeProperties));
    return listCatalogsInfo(params);
  }

  private Catalog[] listCatalogsInfo(Map<String, String> params) {
    CatalogListResponse resp =
        restClient.get(
            String.format("api/metalakes/%s/catalogs", RESTUtils.encodeString(this.name())),
            params,
            CatalogListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());

    return Arrays.stream(resp.getCatalogs())
        .map(c -> DTOConverters.toCatalog(this.name(), c, restClient))
        .toArray(Catalog[]::new);
  }

  /**
   * Load the catalog with specified identifier.
   *
   * @param catalogName The identifier of the catalog to load.
   * @return The {@link Catalog} with specified identifier.
   * @throws NoSuchCatalogException if the catalog with specified identifier does not exist.
   */
  @Override
  public Catalog loadCatalog(String catalogName) throws NoSuchCatalogException {

    CatalogResponse resp =
        restClient.get(
            String.format(
                API_METALAKES_CATALOGS_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(catalogName)),
            CatalogResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());
    resp.validate();

    return DTOConverters.toCatalog(this.name(), resp.getCatalog(), restClient);
  }

  /**
   * Create a new catalog with specified identifier, type, comment and properties.
   *
   * @param catalogName The identifier of the catalog.
   * @param type The type of the catalog.
   * @param provider The provider of the catalog.
   * @param comment The comment of the catalog.
   * @param properties The properties of the catalog.
   * @return The created {@link Catalog}.
   * @throws NoSuchMetalakeException if the metalake with specified namespace does not exist.
   * @throws CatalogAlreadyExistsException if the catalog with specified identifier already exists.
   */
  @Override
  public Catalog createCatalog(
      String catalogName,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties)
      throws NoSuchMetalakeException, CatalogAlreadyExistsException {
    return createCatalog(
        catalogName,
        type,
        provider,
        comment,
        properties,
        Collections.emptyMap(),
        Collections.emptyMap());
  }

  /**
   * Create a new catalog with specified identifier, type, comment, properties, and optional secret
   * maps.
   *
   * @param catalogName The identifier of the catalog.
   * @param type The type of the catalog.
   * @param provider The provider of the catalog.
   * @param comment The comment of the catalog.
   * @param properties The properties of the catalog.
   * @param secretBindings Optional property key → binding ({@code provider} + {@code plaintext})
   *     for write-through.
   * @param secretReferences Optional property key → secret locator ({@code provider} plus
   *     provider-specific attributes).
   * @return The created {@link Catalog}.
   * @throws NoSuchMetalakeException if the metalake with specified namespace does not exist.
   * @throws CatalogAlreadyExistsException if the catalog with specified identifier already exists.
   */
  @Override
  public Catalog createCatalog(
      String catalogName,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties,
      Map<String, SecretBinding> secretBindings,
      Map<String, SecretReference> secretReferences)
      throws NoSuchMetalakeException, CatalogAlreadyExistsException {
    CatalogCreateRequest req =
        new CatalogCreateRequest(
            catalogName,
            type,
            provider,
            comment,
            properties,
            SecretBindingDTO.fromSecretBindings(secretBindings),
            SecretReferenceDTO.fromSecretReferences(secretReferences));
    req.validate();

    CatalogResponse resp =
        restClient.post(
            String.format("api/metalakes/%s/catalogs", RESTUtils.encodeString(this.name())),
            req,
            CatalogResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());
    resp.validate();

    return DTOConverters.toCatalog(this.name(), resp.getCatalog(), restClient);
  }

  /**
   * Alter the catalog with specified identifier by applying the changes.
   *
   * @param catalogName the identifier of the catalog.
   * @param changes the changes to apply to the catalog.
   * @return the altered {@link Catalog}.
   * @throws NoSuchCatalogException if the catalog with specified identifier does not exist.
   * @throws IllegalArgumentException if the changes are invalid.
   */
  @Override
  public Catalog alterCatalog(String catalogName, CatalogChange... changes)
      throws NoSuchCatalogException, IllegalArgumentException {
    List<CatalogUpdateRequest> reqs =
        Arrays.stream(changes)
            .map(DTOConverters::toCatalogUpdateRequest)
            .collect(Collectors.toList());
    CatalogUpdatesRequest updatesRequest = new CatalogUpdatesRequest(reqs);
    updatesRequest.validate();

    CatalogResponse resp =
        restClient.put(
            String.format(
                API_METALAKES_CATALOGS_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(catalogName)),
            updatesRequest,
            CatalogResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());
    resp.validate();

    return DTOConverters.toCatalog(this.name(), resp.getCatalog(), restClient);
  }

  /**
   * Drop a catalog with specified name. If the force flag is true, it will:
   *
   * <ul>
   *   <li>Cascade drop all sub-entities (schemas, tables, etc.) of the catalog in Gravitino store.
   *   <li>Drop the catalog even if it is in use.
   *   <li>External resources (e.g. database, table, etc.) associated with sub-entities will not be
   *       dropped unless it is managed (such as managed fileset).
   * </ul>
   *
   * @param catalogName The identifier of the catalog.
   * @param force Whether to force the drop.
   * @return True if the catalog was dropped, false if the catalog does not exist.
   * @throws NonEmptyEntityException If the catalog is not empty and force is false.
   * @throws CatalogInUseException If the catalog is in use and force is false.
   */
  @Override
  public boolean dropCatalog(String catalogName, boolean force)
      throws NonEmptyEntityException, CatalogInUseException {
    Map<String, String> params = new HashMap<>();
    params.put("force", String.valueOf(force));

    DropResponse resp =
        restClient.delete(
            String.format(
                API_METALAKES_CATALOGS_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(catalogName)),
            params,
            DropResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());
    resp.validate();
    return resp.dropped();
  }

  @Override
  public void enableCatalog(String catalogName) throws NoSuchCatalogException {
    CatalogSetRequest req = new CatalogSetRequest(true);

    ErrorResponse resp =
        restClient.patch(
            String.format(
                API_METALAKES_CATALOGS_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(catalogName)),
            req,
            ErrorResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());

    if (resp.getCode() == 0) {
      return;
    }

    ErrorHandlers.catalogErrorHandler().accept(resp);
  }

  @Override
  public void disableCatalog(String catalogName) throws NoSuchCatalogException {
    CatalogSetRequest req = new CatalogSetRequest(false);

    ErrorResponse resp =
        restClient.patch(
            String.format(
                API_METALAKES_CATALOGS_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(catalogName)),
            req,
            ErrorResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());

    if (resp.getCode() == 0) {
      return;
    }

    ErrorHandlers.catalogErrorHandler().accept(resp);
  }

  /**
   * Test whether a catalog can be created successfully with the specified parameters, without
   * actually creating it.
   *
   * @param catalogName the name of the catalog.
   * @param type the type of the catalog.
   * @param provider the provider of the catalog.
   * @param comment the comment of the catalog.
   * @param properties the properties of the catalog.
   * @throws Exception if the test failed.
   */
  @Override
  public void testConnection(
      String catalogName,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties)
      throws Exception {
    testConnection(
        catalogName,
        type,
        provider,
        comment,
        properties,
        Collections.emptyMap(),
        Collections.emptyMap());
  }

  /**
   * Test whether a catalog can be created successfully with the specified parameters, without
   * actually creating it. Secrets are resolved the same way as in {@link #createCatalog(String,
   * Catalog.Type, String, String, Map, Map, Map)}.
   *
   * @param catalogName the name of the catalog.
   * @param type the type of the catalog.
   * @param provider the provider of the catalog.
   * @param comment the comment of the catalog.
   * @param properties the properties of the catalog.
   * @param secretBindings optional property key → binding ({@code provider} + {@code plaintext}).
   *     The plaintext is used only for this test and is never persisted.
   * @param secretReferences optional property key → secret locator ({@code provider} plus
   *     provider-specific attributes).
   * @throws Exception if the test failed.
   */
  @Override
  public void testConnection(
      String catalogName,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties,
      Map<String, SecretBinding> secretBindings,
      Map<String, SecretReference> secretReferences)
      throws Exception {
    CatalogCreateRequest req =
        new CatalogCreateRequest(
            catalogName,
            type,
            provider,
            comment,
            properties,
            SecretBindingDTO.fromSecretBindings(secretBindings),
            SecretReferenceDTO.fromSecretReferences(secretReferences));
    req.validate();

    // The response maybe a `BaseResponse` (test successfully)  or an `ErrorResponse` (test failed),
    // we use the `ErrorResponse` here because it contains all fields of `BaseResponse` (code field
    // only)
    ErrorResponse resp =
        restClient.post(
            String.format(
                "api/metalakes/%s/catalogs/testConnection", RESTUtils.encodeString(this.name())),
            req,
            ErrorResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());

    if (resp.getCode() == 0) {
      return;
    }

    // Throw the corresponding exception
    ErrorHandlers.catalogErrorHandler().accept(resp);
  }

  @Override
  public void testConnection(String catalogName) throws Exception {
    ErrorResponse resp =
        restClient.post(
            String.format(
                API_METALAKES_CATALOGS_PATH + "/testConnection",
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(catalogName)),
            null,
            ErrorResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());

    if (resp.getCode() == 0) {
      return;
    }

    ErrorHandlers.catalogErrorHandler().accept(resp);
  }

  /**
   * Test the connection of an existing catalog with proposed changes without persisting them.
   *
   * @param catalogName the name of the existing catalog.
   * @param changes the proposed changes to apply temporarily.
   * @throws Exception if the test failed.
   */
  @Override
  public void testConnection(String catalogName, CatalogChange... changes) throws Exception {
    Preconditions.checkArgument(changes != null, "changes must not be null");
    if (changes.length == 0) {
      testConnection(catalogName);
      return;
    }

    List<CatalogUpdateRequest> requests =
        Arrays.stream(changes)
            .map(DTOConverters::toCatalogUpdateRequest)
            .collect(Collectors.toList());
    CatalogUpdatesRequest updatesRequest = new CatalogUpdatesRequest(requests);
    updatesRequest.validate();

    ErrorResponse resp =
        restClient.post(
            String.format(
                API_METALAKES_CATALOGS_PATH + "/testConnection",
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(catalogName)),
            updatesRequest,
            ErrorResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.catalogErrorHandler());

    if (resp.getCode() == 0) {
      return;
    }

    ErrorHandlers.catalogErrorHandler().accept(resp);
  }

  @Override
  public SupportsRoles supportsRoles() {
    return this;
  }

  @Override
  public SupportsSecrets supportsSecrets() {
    return this;
  }

  @Override
  public Map<String, String> getSecrets() {
    return metadataObjectSecretOperations.getSecrets();
  }

  /**
   * List all the tag names under a metalake.
   *
   * @return A list of the tag names under the current metalake.
   * @throws NoSuchMetalakeException If the metalake does not exist.
   */
  @Override
  public String[] listTags() throws NoSuchMetalakeException {
    NameListResponse resp =
        restClient.get(
            String.format(API_METALAKES_TAGS_PATH, RESTUtils.encodeString(this.name())),
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.tagErrorHandler());
    resp.validate();
    return resp.getNames();
  }

  /**
   * List all the tags with detailed information under the current metalake.
   *
   * @return A list of {@link Tag} under the current metalake.
   * @throws NoSuchMetalakeException If the metalake does not exist.
   */
  @Override
  public Tag[] listTagsInfo() throws NoSuchMetalakeException {
    Map<String, String> params = ImmutableMap.of("details", "true");
    TagListResponse resp =
        restClient.get(
            String.format(API_METALAKES_TAGS_PATH, RESTUtils.encodeString(this.name())),
            params,
            TagListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.tagErrorHandler());
    resp.validate();

    return Arrays.stream(resp.getTags())
        .map(t -> new GenericTag(t, restClient, this.name()))
        .toArray(Tag[]::new);
  }

  /**
   * Get a tag by its name under the current metalake.
   *
   * @param name The name of the tag.
   * @return The tag.
   * @throws NoSuchTagException If the tag does not exist.
   */
  @Override
  public Tag getTag(String name) throws NoSuchTagException {
    Preconditions.checkArgument(StringUtils.isNotBlank(name), "tag name must not be null or empty");

    TagResponse resp =
        restClient.get(
            String.format(API_METALAKES_TAGS_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(name),
            TagResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.tagErrorHandler());
    resp.validate();

    return new GenericTag(resp.getTag(), restClient, this.name());
  }

  /**
   * Create a tag under the current metalake.
   *
   * @param name The name of the tag.
   * @param comment The comment of the tag.
   * @param properties The properties of the tag.
   * @return The created tag.
   * @throws TagAlreadyExistsException If the tag already exists.
   */
  @Override
  public Tag createTag(String name, String comment, Map<String, String> properties)
      throws TagAlreadyExistsException {
    return createTag(name, comment, properties, TagValueConstraint.anyValue());
  }

  /**
   * Create a tag under the current metalake with an assignment value constraint.
   *
   * @param name The name of the tag.
   * @param comment The comment of the tag.
   * @param properties The properties of the tag.
   * @param valueConstraint The assignment value constraint of the tag.
   * @return The created tag.
   * @throws TagAlreadyExistsException If the tag already exists.
   */
  @Override
  public Tag createTag(
      String name,
      String comment,
      Map<String, String> properties,
      TagValueConstraint valueConstraint)
      throws TagAlreadyExistsException {
    Preconditions.checkArgument(StringUtils.isNotBlank(name), "tag name must not be null or empty");
    TagValueConstraint normalizedConstraint =
        valueConstraint == null ? TagValueConstraint.anyValue() : valueConstraint;
    String[] allowedValues;
    switch (normalizedConstraint.type()) {
      case ANY_VALUE:
        allowedValues = null;
        break;
      case NO_VALUE:
        allowedValues = new String[0];
        break;
      case ALLOWED_VALUES:
        allowedValues = normalizedConstraint.allowedValues();
        break;
      default:
        throw new IllegalArgumentException(
            "Unknown tag value constraint: " + normalizedConstraint.type());
    }

    TagCreateRequest req = new TagCreateRequest(name, comment, properties, allowedValues);
    req.validate();

    TagResponse resp =
        restClient.post(
            String.format(API_METALAKES_TAGS_PATH, RESTUtils.encodeString(this.name())),
            req,
            TagResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.tagErrorHandler());
    resp.validate();

    return new GenericTag(resp.getTag(), restClient, this.name());
  }

  /**
   * Alter a tag under the current metalake.
   *
   * @param name The name of the tag.
   * @param changes The changes to apply to the tag.
   * @return The altered tag.
   * @throws NoSuchTagException If the tag does not exist.
   * @throws IllegalArgumentException If the changes cannot be applied to the tag.
   */
  @Override
  public Tag alterTag(String name, TagChange... changes)
      throws NoSuchTagException, IllegalArgumentException, TagAlreadyExistsException {
    Preconditions.checkArgument(StringUtils.isNotBlank(name), "tag name must not be null or empty");
    List<TagUpdateRequest> updates =
        Arrays.stream(changes).map(DTOConverters::toTagUpdateRequest).collect(Collectors.toList());
    TagUpdatesRequest req = new TagUpdatesRequest(updates);
    req.validate();

    TagResponse resp =
        restClient.put(
            String.format(API_METALAKES_TAGS_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(name),
            req,
            TagResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.tagErrorHandler());
    resp.validate();

    return new GenericTag(resp.getTag(), restClient, this.name());
  }

  /**
   * Delete a tag under the current metalake.
   *
   * @param name The name of the tag.
   * @return True if the tag is deleted, false if the tag does not exist.
   */
  @Override
  public boolean deleteTag(String name) {
    Preconditions.checkArgument(StringUtils.isNotBlank(name), "tag name must not be null or empty");

    DropResponse resp =
        restClient.delete(
            String.format(API_METALAKES_TAGS_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(name),
            DropResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.tagErrorHandler());
    resp.validate();
    return resp.dropped();
  }

  @Override
  public PolicyTagAssociation[] listPolicyAssociationsForTag(String tagName) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(tagName), "tag name must not be null or empty");
    PolicyForTagAssociationListResponse response =
        restClient.get(
            policyTagPath(tagName),
            ImmutableMap.of("details", "true"),
            PolicyForTagAssociationListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.tagErrorHandler());
    response.validate();
    Tag tag = getTag(tagName);
    return Arrays.stream(response.getAssociations())
        .map(
            association ->
                new GenericPolicyTagAssociation(
                    new GenericPolicy(association.getPolicy()),
                    tag,
                    association.getSelector().toSelector()))
        .toArray(PolicyTagAssociation[]::new);
  }

  @Override
  public PolicyTagAssociation addPolicyForTag(
      String tagName, String policyName, PolicyAssociationSelector selector) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(tagName), "tag name must not be null or empty");
    Preconditions.checkArgument(
        StringUtils.isNotBlank(policyName), "policy name must not be null or empty");
    PolicyTagAddRequest request =
        new PolicyTagAddRequest(PolicyAssociationSelectorDTO.fromSelector(selector));
    PolicyTagAssociationResponse response =
        restClient.post(
            policyTagPath(tagName) + "/" + RESTUtils.encodeString(policyName),
            request,
            PolicyTagAssociationResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.tagErrorHandler());
    response.validate();
    return new GenericPolicyTagAssociation(
        getPolicy(response.getPolicy()),
        getTag(response.getTag()),
        response.getSelector().toSelector());
  }

  @Override
  public void removePolicyFromTag(String tagName, String policyName) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(tagName), "tag name must not be null or empty");
    Preconditions.checkArgument(
        StringUtils.isNotBlank(policyName), "policy name must not be null or empty");
    restClient.delete(
        policyTagPath(tagName) + "/" + RESTUtils.encodeString(policyName),
        BaseResponse.class,
        Collections.emptyMap(),
        ErrorHandlers.tagErrorHandler());
  }

  /**
   * List all the policies under the current metalake.
   *
   * @return A list of the policy names under the current metalake.
   * @throws NoSuchMetalakeException If the metalake does not exist.
   */
  @Override
  public String[] listPolicies() throws NoSuchMetalakeException {
    NameListResponse resp =
        restClient.get(
            String.format(API_METALAKES_POLICIES_PATH, RESTUtils.encodeString(this.name())),
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.policyErrorHandler());
    resp.validate();
    return resp.getNames();
  }

  /**
   * List all the policies with detailed information under the current metalake.
   *
   * @return A list of {@link Policy} under the current metalake.
   * @throws NoSuchMetalakeException If the metalake does not exist.
   */
  @Override
  public Policy[] listPolicyInfos() throws NoSuchMetalakeException {
    Map<String, String> params = ImmutableMap.of("details", "true");
    PolicyListResponse resp =
        restClient.get(
            String.format(API_METALAKES_POLICIES_PATH, RESTUtils.encodeString(this.name())),
            params,
            PolicyListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.policyErrorHandler());
    resp.validate();

    return Arrays.stream(resp.getPolicies()).map(p -> new GenericPolicy(p)).toArray(Policy[]::new);
  }

  /**
   * Get a policy by its name under the current metalake.
   *
   * @param name The name of the policy.
   * @return The policy.
   * @throws NoSuchPolicyException If the policy does not exist.
   */
  @Override
  public Policy getPolicy(String name) throws NoSuchPolicyException {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(name), "policy name must not be null or empty");

    PolicyResponse resp =
        restClient.get(
            String.format(API_METALAKES_POLICIES_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(name),
            PolicyResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.policyErrorHandler());
    resp.validate();

    return new GenericPolicy(resp.getPolicy());
  }

  /**
   * Create a new policy under the current metalake.
   *
   * @param name The name of the policy.
   * @param type The type of the policy.
   * @param comment The comment of the policy.
   * @param enabled Whether the policy is enabled or not.
   * @param content The content of the policy.
   * @return The created policy.
   * @throws PolicyAlreadyExistsException If the policy already exists.
   */
  @Override
  public Policy createPolicy(
      String name, String type, String comment, boolean enabled, PolicyContent content)
      throws PolicyAlreadyExistsException {
    PolicyCreateRequest req = new PolicyCreateRequest(name, type, comment, enabled, toDTO(content));
    req.validate();

    PolicyResponse resp =
        restClient.post(
            String.format(API_METALAKES_POLICIES_PATH, RESTUtils.encodeString(this.name())),
            req,
            PolicyResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.policyErrorHandler());
    resp.validate();

    return new GenericPolicy(resp.getPolicy());
  }

  /**
   * Enable a policy under the current metalake. If the policy is already enabled, this method does
   * nothing.
   *
   * @param name The name of the policy to enable.
   * @throws NoSuchPolicyException If the policy does not exist.
   */
  @Override
  public void enablePolicy(String name) throws NoSuchPolicyException {
    setPolicyEnabled(name, true);
  }

  /**
   * Disable a policy under the current metalake. If the policy is already disabled, this method
   * does nothing.
   *
   * @param name The name of the policy to disable.
   * @throws NoSuchPolicyException If the policy does not exist.
   */
  @Override
  public void disablePolicy(String name) throws NoSuchPolicyException {
    setPolicyEnabled(name, false);
  }

  /**
   * Alter a policy under the current metalake by applying the changes.
   *
   * @param name The name of the policy.
   * @param changes The changes to apply to the policy.
   * @return The altered policy.
   * @throws NoSuchPolicyException If the policy does not exist.
   * @throws IllegalArgumentException If the changes cannot be applied to the policy.
   */
  @Override
  public Policy alterPolicy(String name, PolicyChange... changes)
      throws NoSuchPolicyException, IllegalArgumentException {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(name), "policy name must not be null or empty");
    List<PolicyUpdateRequest> updates =
        Arrays.stream(changes)
            .map(DTOConverters::toPolicyUpdateRequest)
            .collect(Collectors.toList());
    PolicyUpdatesRequest req = new PolicyUpdatesRequest(updates);
    req.validate();

    PolicyResponse resp =
        restClient.put(
            String.format(API_METALAKES_POLICIES_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(name),
            req,
            PolicyResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.policyErrorHandler());
    resp.validate();

    return new GenericPolicy(resp.getPolicy());
  }

  /**
   * Deletes a policy under the current metalake.
   *
   * @param name The name of the policy.
   * @return True if the policy was deleted, false if the policy does not exist.
   */
  @Override
  public boolean deletePolicy(String name) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(name), "policy name must not be null or empty");

    DropResponse resp =
        restClient.delete(
            String.format(API_METALAKES_POLICIES_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(name),
            DropResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.policyErrorHandler());
    resp.validate();
    return resp.dropped();
  }

  @Override
  public PolicyTagAssociation[] listTagAssociationsForPolicy(String policyName) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(policyName), "policy name must not be null or empty");
    TagForPolicyAssociationListResponse response =
        restClient.get(
            tagPolicyPath(policyName),
            ImmutableMap.of("details", "true"),
            TagForPolicyAssociationListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.policyErrorHandler());
    response.validate();
    Policy policy = getPolicy(policyName);
    return Arrays.stream(response.getAssociations())
        .map(
            association ->
                new GenericPolicyTagAssociation(
                    policy,
                    new GenericTag(association.getTag(), restClient, this.name()),
                    association.getSelector().toSelector()))
        .toArray(PolicyTagAssociation[]::new);
  }

  /** {@inheritDoc} */
  @Override
  public String[] listDomains() {
    NameListResponse response =
        restClient.get(
            String.format(API_METALAKES_DOMAINS_PATH, RESTUtils.encodeString(name())),
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.domainErrorHandler());
    response.validate();
    return response.getNames();
  }

  /** {@inheritDoc} */
  @Override
  public Domain[] listDomainsInfo() {
    DomainListResponse response =
        restClient.get(
            String.format(API_METALAKES_DOMAINS_PATH, RESTUtils.encodeString(name())),
            ImmutableMap.of("details", "true"),
            DomainListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.domainErrorHandler());
    response.validate();
    return Arrays.stream(response.getDomains())
        .map(dto -> new GenericDomain(dto, restClient, name()))
        .toArray(Domain[]::new);
  }

  /** {@inheritDoc} */
  @Override
  public Domain getDomain(String name) {
    DomainResponse response =
        restClient.get(
            GenericDomain.domainPath(name(), name),
            DomainResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.domainErrorHandler());
    response.validate();
    return new GenericDomain(response.getDomain(), restClient, name());
  }

  /** {@inheritDoc} */
  @Override
  public Domain createDomain(
      String name,
      @Nullable String comment,
      @Nullable Map<String, String> properties,
      String backingTag,
      boolean createBackingTag) {
    Preconditions.checkArgument(backingTag != null, "backingTag must not be null");
    DomainCreateRequest request =
        new DomainCreateRequest(
            name,
            comment,
            properties,
            null,
            new DomainCreateRequest.BackingTag(backingTag, createBackingTag));
    request.validate();
    DomainResponse response =
        restClient.post(
            String.format(API_METALAKES_DOMAINS_PATH, RESTUtils.encodeString(name())),
            request,
            DomainResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.domainErrorHandler());
    response.validate();
    return new GenericDomain(response.getDomain(), restClient, name());
  }

  /** {@inheritDoc} */
  @Override
  public Domain alterDomain(String name, DomainChange... changes) {
    Preconditions.checkArgument(changes != null, "domain changes must not be null");
    DomainUpdatesRequest request =
        new DomainUpdatesRequest(
            Arrays.stream(changes)
                .map(DTOConverters::toDomainUpdateRequest)
                .collect(Collectors.toList()));
    request.validate();
    DomainResponse response =
        restClient.put(
            GenericDomain.domainPath(name(), name),
            request,
            DomainResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.domainErrorHandler());
    response.validate();
    return new GenericDomain(response.getDomain(), restClient, name());
  }

  /** {@inheritDoc} */
  @Override
  public boolean deleteDomain(String name) {
    DropResponse response =
        restClient.delete(
            GenericDomain.domainPath(name(), name),
            DropResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.domainErrorHandler());
    response.validate();
    return response.dropped();
  }

  private String policyTagPath(String tagName) {
    return String.format(API_METALAKES_TAGS_PATH, RESTUtils.encodeString(this.name()))
        + "/"
        + RESTUtils.encodeString(tagName)
        + "/policies";
  }

  private String tagPolicyPath(String policyName) {
    return String.format(API_METALAKES_POLICIES_PATH, RESTUtils.encodeString(this.name()))
        + "/"
        + RESTUtils.encodeString(policyName)
        + "/tags";
  }

  /**
   * Adds a new User.
   *
   * @param user The name of the User.
   * @return The added User instance.
   * @throws UserAlreadyExistsException If a User with the same name already exists.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If adding the User encounters storage issues.
   */
  public User addUser(String user) throws UserAlreadyExistsException, NoSuchMetalakeException {
    UserAddRequest req = new UserAddRequest(user);
    req.validate();

    UserResponse resp =
        restClient.post(
            String.format(
                API_METALAKES_USERS_PATH, RESTUtils.encodeString(this.name()), BLANK_PLACEHOLDER),
            req,
            UserResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.userErrorHandler());
    resp.validate();

    return resp.getUser();
  }

  /**
   * Removes a User.
   *
   * @param user The name of the User.
   * @return True if the User was successfully removed, false only when there's no such user,
   *     otherwise it will throw an exception.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If removing the User encounters storage issues.
   */
  public boolean removeUser(String user) throws NoSuchMetalakeException {
    RemoveResponse resp =
        restClient.delete(
            String.format(
                API_METALAKES_USERS_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(user)),
            RemoveResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.userErrorHandler());
    resp.validate();

    return resp.removed();
  }

  /**
   * Gets a User.
   *
   * @param user The name of the User.
   * @return The getting User instance.
   * @throws NoSuchUserException If the User with the given name does not exist.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If getting the User encounters storage issues.
   */
  public User getUser(String user) throws NoSuchUserException, NoSuchMetalakeException {
    UserResponse resp =
        restClient.get(
            String.format(
                API_METALAKES_USERS_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(user)),
            UserResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.userErrorHandler());
    resp.validate();

    return resp.getUser();
  }

  /**
   * Lists the users.
   *
   * @return The User list.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   */
  public User[] listUsers() throws NoSuchMetalakeException {
    Map<String, String> params = new HashMap<>();
    params.put("details", "true");

    UserListResponse resp =
        restClient.get(
            String.format(
                API_METALAKES_USERS_PATH, RESTUtils.encodeString(this.name()), BLANK_PLACEHOLDER),
            params,
            UserListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.userErrorHandler());
    resp.validate();

    return resp.getUsers();
  }

  /**
   * Lists the usernames.
   *
   * @return The username list.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   */
  public String[] listUserNames() throws NoSuchMetalakeException {
    NameListResponse resp =
        restClient.get(
            String.format(
                API_METALAKES_USERS_PATH, RESTUtils.encodeString(this.name()), BLANK_PLACEHOLDER),
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.userErrorHandler());
    resp.validate();

    return resp.getNames();
  }

  /**
   * Adds a new Group.
   *
   * @param group The name of the Group.
   * @return The Added Group instance.
   * @throws GroupAlreadyExistsException If a Group with the same name already exists.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If adding the Group encounters storage issues.
   */
  public Group addGroup(String group) throws GroupAlreadyExistsException, NoSuchMetalakeException {
    GroupAddRequest req = new GroupAddRequest(group);
    req.validate();

    GroupResponse resp =
        restClient.post(
            String.format(
                API_METALAKES_GROUPS_PATH, RESTUtils.encodeString(this.name()), BLANK_PLACEHOLDER),
            req,
            GroupResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.groupErrorHandler());
    resp.validate();

    return resp.getGroup();
  }

  /**
   * Removes a Group.
   *
   * @param group THe name of the Group.
   * @return True if the Group was successfully removed, false only when there's no such group,
   *     otherwise it will throw an exception.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If removing the Group encounters storage issues.
   */
  public boolean removeGroup(String group) throws NoSuchMetalakeException {
    RemoveResponse resp =
        restClient.delete(
            String.format(
                API_METALAKES_GROUPS_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(group)),
            RemoveResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.groupErrorHandler());
    resp.validate();

    return resp.removed();
  }

  /**
   * Gets a Group.
   *
   * @param group The name of the Group.
   * @return The getting Group instance.
   * @throws NoSuchGroupException If the Group with the given name does not exist.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If getting the Group encounters storage issues.
   */
  public Group getGroup(String group) throws NoSuchGroupException, NoSuchMetalakeException {
    GroupResponse resp =
        restClient.get(
            String.format(
                API_METALAKES_GROUPS_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(group)),
            GroupResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.groupErrorHandler());
    resp.validate();

    return resp.getGroup();
  }

  /**
   * Lists the groups
   *
   * @return The Group list
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   */
  public Group[] listGroups() throws NoSuchMetalakeException {
    Map<String, String> params = new HashMap<>();
    params.put("details", "true");

    GroupListResponse resp =
        restClient.get(
            String.format(
                API_METALAKES_GROUPS_PATH, RESTUtils.encodeString(this.name()), BLANK_PLACEHOLDER),
            params,
            GroupListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.groupErrorHandler());
    resp.validate();
    return resp.getGroups();
  }

  /**
   * Lists the group names
   *
   * @return The Group Name List
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   */
  public String[] listGroupNames() throws NoSuchMetalakeException {
    NameListResponse resp =
        restClient.get(
            String.format(
                API_METALAKES_GROUPS_PATH, RESTUtils.encodeString(this.name()), BLANK_PLACEHOLDER),
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.groupErrorHandler());
    resp.validate();
    return resp.getNames();
  }

  /**
   * Gets a Role.
   *
   * @param role The name of the Role.
   * @return The getting Role instance.
   * @throws NoSuchRoleException If the Role with the given name does not exist.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If getting the Role encounters storage issues.
   */
  public Role getRole(String role) throws NoSuchRoleException, NoSuchMetalakeException {
    RoleResponse resp =
        restClient.get(
            String.format(
                API_METALAKES_ROLES_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(role)),
            RoleResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.roleErrorHandler());
    resp.validate();

    return resp.getRole();
  }

  /**
   * Deletes a Role.
   *
   * @param role The name of the Role.
   * @return True if the Role was successfully deleted, false only when there's no such role,
   *     otherwise it will throw an exception.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If deleting the Role encounters storage issues.
   */
  public boolean deleteRole(String role) throws NoSuchMetalakeException {
    DropResponse resp =
        restClient.delete(
            String.format(
                API_METALAKES_ROLES_PATH,
                RESTUtils.encodeString(this.name()),
                RESTUtils.encodeString(role)),
            DropResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.roleErrorHandler());
    resp.validate();

    return resp.dropped();
  }

  /**
   * Creates a new Role.
   *
   * @param role The name of the Role.
   * @param properties The properties of the Role.
   * @param securableObjects The securable objects of the Role.
   * @return The created Role instance.
   * @throws RoleAlreadyExistsException If a Role with the same name already exists.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws IllegalMetadataObjectException If the securable object is invalid
   * @throws RuntimeException If creating the Role encounters storage issues.
   */
  public Role createRole(
      String role, Map<String, String> properties, List<SecurableObject> securableObjects)
      throws RoleAlreadyExistsException, NoSuchMetalakeException, IllegalMetadataObjectException {
    RoleCreateRequest req =
        new RoleCreateRequest(
            role,
            properties,
            securableObjects.stream()
                .map(DTOConverters::toSecurableObject)
                .toArray(SecurableObjectDTO[]::new));
    req.validate();

    RoleResponse resp =
        restClient.post(
            String.format(
                API_METALAKES_ROLES_PATH, RESTUtils.encodeString(this.name()), BLANK_PLACEHOLDER),
            req,
            RoleResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.roleErrorHandler());
    resp.validate();

    return resp.getRole();
  }

  /**
   * Lists the role names.
   *
   * @return The role name list.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   */
  public String[] listRoleNames() {
    NameListResponse resp =
        restClient.get(
            String.format(
                API_METALAKES_ROLES_PATH, RESTUtils.encodeString(this.name()), BLANK_PLACEHOLDER),
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.roleErrorHandler());
    resp.validate();

    return resp.getNames();
  }

  /**
   * Grant roles to a user.
   *
   * @param user The name of the User.
   * @param roles The names of the Role.
   * @return The Group after granted.
   * @throws NoSuchUserException If the User with the given name does not exist.
   * @throws IllegalRoleException If the Role with the given name is invalid.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If granting roles to a user encounters storage issues.
   */
  public User grantRolesToUser(List<String> roles, String user)
      throws NoSuchUserException, IllegalRoleException, NoSuchMetalakeException {
    RoleGrantRequest request = new RoleGrantRequest(roles);
    request.validate();

    UserResponse resp =
        restClient.put(
            String.format(
                API_PERMISSION_PATH,
                RESTUtils.encodeString(this.name()),
                String.format("users/%s/grant", RESTUtils.encodeString(user))),
            request,
            UserResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.permissionOperationErrorHandler());
    resp.validate();

    return resp.getUser();
  }

  /**
   * Grant roles to a group.
   *
   * @param group The name of the Group.
   * @param roles The names of the Role.
   * @return The Group after granted.
   * @throws NoSuchGroupException If the Group with the given name does not exist.
   * @throws IllegalRoleException If the Role with the given name is invalid.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If granting roles to a group encounters storage issues.
   */
  public Group grantRolesToGroup(List<String> roles, String group)
      throws NoSuchGroupException, NoSuchRoleException, NoSuchMetalakeException {
    RoleGrantRequest request = new RoleGrantRequest(roles);
    request.validate();

    GroupResponse resp =
        restClient.put(
            String.format(
                API_PERMISSION_PATH,
                RESTUtils.encodeString(this.name()),
                String.format("groups/%s/grant", RESTUtils.encodeString(group))),
            request,
            GroupResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.permissionOperationErrorHandler());
    resp.validate();

    return resp.getGroup();
  }

  /**
   * Revoke roles from a user.
   *
   * @param user The name of the User.
   * @param roles The names of the Role.
   * @return The User after revoked.
   * @throws NoSuchUserException If the User with the given name does not exist.
   * @throws IllegalRoleException If the Role with the given name is invalid.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If revoking roles from a user encounters storage issues.
   */
  public User revokeRolesFromUser(List<String> roles, String user)
      throws NoSuchUserException, NoSuchRoleException, NoSuchMetalakeException {
    RoleRevokeRequest request = new RoleRevokeRequest(roles);
    request.validate();

    UserResponse resp =
        restClient.put(
            String.format(
                API_PERMISSION_PATH,
                RESTUtils.encodeString(this.name()),
                String.format("users/%s/revoke", RESTUtils.encodeString(user))),
            request,
            UserResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.permissionOperationErrorHandler());
    resp.validate();

    return resp.getUser();
  }

  /**
   * Revoke roles from a group.
   *
   * @param group The name of the Group.
   * @param roles The names of the Role.
   * @return The Group after revoked.
   * @throws NoSuchGroupException If the Group with the given name does not exist.
   * @throws IllegalRoleException If the Role with the given name is invalid.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws RuntimeException If revoking roles from a group encounters storage issues.
   */
  public Group revokeRolesFromGroup(List<String> roles, String group)
      throws NoSuchGroupException, IllegalRoleException, NoSuchMetalakeException {
    RoleRevokeRequest request = new RoleRevokeRequest(roles);
    request.validate();

    GroupResponse resp =
        restClient.put(
            String.format(
                API_PERMISSION_PATH,
                RESTUtils.encodeString(this.name()),
                String.format("groups/%s/revoke", RESTUtils.encodeString(group))),
            request,
            GroupResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.permissionOperationErrorHandler());
    resp.validate();

    return resp.getGroup();
  }

  /**
   * Grant privileges to a role.
   *
   * @param role The name of the role.
   * @param privileges The privileges to grant.
   * @param object The object is associated with privileges to grant.
   * @return The role after granted.
   * @throws NoSuchRoleException If the role with the given name does not exist.
   * @throws NoSuchMetadataObjectException If the metadata object with the given name does not
   *     exist.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws IllegalPrivilegeException If any privilege can't be bind to the metadata object.
   * @throws RuntimeException If granting privileges to a role encounters storage issues.
   */
  public Role grantPrivilegesToRole(String role, MetadataObject object, List<Privilege> privileges)
      throws NoSuchRoleException,
          NoSuchMetadataObjectException,
          NoSuchMetalakeException,
          IllegalPrivilegeException {
    Set<Privilege> privilegeSet = Sets.newHashSet(privileges);
    return grantPrivilegesToRole(role, object, privilegeSet);
  }

  /**
   * Grant privileges to a role.
   *
   * @param role The name of the role.
   * @param privileges The privileges to grant.
   * @param object The object is associated with privileges to grant.
   * @return The role after granted.
   * @throws NoSuchRoleException If the role with the given name does not exist.
   * @throws NoSuchMetadataObjectException If the metadata object with the given name does not
   *     exist.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws IllegalPrivilegeException If any privilege can't be bind to the metadata object.
   * @throws RuntimeException If granting privileges to a role encounters storage issues.
   */
  public Role grantPrivilegesToRole(String role, MetadataObject object, Set<Privilege> privileges)
      throws NoSuchRoleException,
          NoSuchMetadataObjectException,
          NoSuchMetalakeException,
          IllegalPrivilegeException {
    PrivilegeGrantRequest request =
        new PrivilegeGrantRequest(DTOConverters.toPrivileges(privileges));
    request.validate();

    RoleResponse resp =
        restClient.put(
            String.format(
                API_PERMISSION_PATH,
                RESTUtils.encodeString(this.name()),
                String.format(
                    "roles/%s/%s/%s/grant",
                    RESTUtils.encodeString(role),
                    object.type().name().toLowerCase(Locale.ROOT),
                    RESTUtils.encodeMetadataObjectName(object))),
            request,
            RoleResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.permissionOperationErrorHandler());

    resp.validate();

    return resp.getRole();
  }

  /**
   * Revoke privileges from a role.
   *
   * @param role The name of the role.
   * @param privileges The privileges to revoke.
   * @param object The object is associated with privileges to revoke.
   * @return The role after revoked.
   * @throws NoSuchRoleException If the role with the given name does not exist.
   * @throws NoSuchMetadataObjectException If the metadata object with the given name does not
   *     exist.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws IllegalPrivilegeException If any privilege can't be bind to the metadata object.
   * @throws RuntimeException If revoking privileges from a role encounters storage issues.
   * @deprecated use {@link #revokePrivilegesFromRole(String, MetadataObject, Set)} instead.
   */
  @Deprecated
  public Role revokePrivilegesFromRole(
      String role, MetadataObject object, List<Privilege> privileges)
      throws NoSuchRoleException,
          NoSuchMetadataObjectException,
          NoSuchMetalakeException,
          IllegalPrivilegeException {
    Set<Privilege> privilegeSet = Sets.newHashSet(privileges);
    return revokePrivilegesFromRole(role, object, privilegeSet);
  }

  /**
   * Revoke privileges from a role.
   *
   * @param role The name of the role.
   * @param privileges The privileges to revoke.
   * @param object The object is associated with privileges to revoke.
   * @return The role after revoked.
   * @throws NoSuchRoleException If the role with the given name does not exist.
   * @throws NoSuchMetadataObjectException If the metadata object with the given name does not
   *     exist.
   * @throws NoSuchMetalakeException If the Metalake with the given name does not exist.
   * @throws IllegalPrivilegeException If any privilege can't be bind to the metadata object.
   * @throws RuntimeException If revoking privileges from a role encounters storage issues.
   */
  public Role revokePrivilegesFromRole(
      String role, MetadataObject object, Set<Privilege> privileges)
      throws NoSuchRoleException,
          NoSuchMetadataObjectException,
          NoSuchMetalakeException,
          IllegalPrivilegeException {
    PrivilegeRevokeRequest request =
        new PrivilegeRevokeRequest(DTOConverters.toPrivileges(privileges));
    request.validate();

    RoleResponse resp =
        restClient.put(
            String.format(
                API_PERMISSION_PATH,
                RESTUtils.encodeString(this.name()),
                String.format(
                    "roles/%s/%s/%s/revoke",
                    RESTUtils.encodeString(role),
                    object.type().name().toLowerCase(Locale.ROOT),
                    RESTUtils.encodeMetadataObjectName(object))),
            request,
            RoleResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.permissionOperationErrorHandler());

    resp.validate();

    return resp.getRole();
  }

  /**
   * Get the owner of a metadata object.
   *
   * @param object The metadata object
   * @return The owner of the metadata object. If the metadata object doesn't set the owner, it will
   *     return Optional.empty().
   * @throws ForbiddenException If the caller cannot view the owner. The default authorizer also
   *     returns this error when a glossary term or Knowledge Base Article is missing or hidden from
   *     the caller.
   * @throws NoSuchMetadataObjectException If the server reports the metadata object as missing.
   */
  public Optional<Owner> getOwner(MetadataObject object) throws NoSuchMetadataObjectException {
    OwnerResponse resp =
        restClient.get(
            String.format(
                API_METALAKES_OWNERS_PATH,
                RESTUtils.encodeString(this.name()),
                String.format(
                    "%s/%s",
                    object.type().name().toLowerCase(Locale.ROOT),
                    RESTUtils.encodeMetadataObjectName(object))),
            OwnerResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.ownerErrorHandler());
    resp.validate();
    return Optional.ofNullable(resp.getOwner());
  }

  /**
   * Set the owner of a metadata object.
   *
   * @param object The metadata object.
   * @param ownerName The name of the owner
   * @param ownerType The type of the owner, The owner can be a user or a group.
   * @throws ForbiddenException If the caller lacks permission to transfer ownership.
   * @throws NotFoundException If the metadata object isn't found or the owner doesn't exist.
   */
  public void setOwner(MetadataObject object, String ownerName, Owner.Type ownerType)
      throws NotFoundException {
    OwnerSetRequest request = new OwnerSetRequest(ownerName, ownerType);
    request.validate();
    SetResponse resp =
        restClient.put(
            String.format(
                API_METALAKES_OWNERS_PATH,
                RESTUtils.encodeString(this.name()),
                String.format(
                    "%s/%s",
                    object.type().name().toLowerCase(Locale.ROOT),
                    RESTUtils.encodeMetadataObjectName(object))),
            request,
            SetResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.ownerErrorHandler());
    resp.validate();
  }

  @Override
  public String[] listBindingRoleNames() {
    return metadataObjectRoleOperations.listBindingRoleNames();
  }

  @Override
  public List<JobTemplate> listJobTemplates() {
    JobTemplateListResponse resp =
        restClient.get(
            String.format(API_METALAKES_JOB_TEMPLATES_PATH, RESTUtils.encodeString(this.name())),
            ImmutableMap.of("details", "true"),
            JobTemplateListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.jobErrorHandler());
    resp.validate();

    return resp.getJobTemplates().stream()
        .map(org.apache.gravitino.dto.util.DTOConverters::fromDTO)
        .collect(Collectors.toList());
  }

  @Override
  public void registerJobTemplate(JobTemplate jobTemplate)
      throws JobTemplateAlreadyExistsException {
    JobTemplateRegisterRequest req =
        new JobTemplateRegisterRequest(DTOConverters.toJobTemplateDTO(jobTemplate));

    BaseResponse resp =
        restClient.post(
            String.format(API_METALAKES_JOB_TEMPLATES_PATH, RESTUtils.encodeString(this.name())),
            req,
            BaseResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.jobErrorHandler());
    resp.validate();
  }

  @Override
  public JobTemplate getJobTemplate(String jobTemplateName) throws NoSuchJobTemplateException {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(jobTemplateName), "job template name must not be null or empty");

    JobTemplateResponse resp =
        restClient.get(
            String.format(API_METALAKES_JOB_TEMPLATES_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(jobTemplateName),
            JobTemplateResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.jobErrorHandler());
    resp.validate();

    return org.apache.gravitino.dto.util.DTOConverters.fromDTO(resp.getJobTemplate());
  }

  @Override
  public boolean deleteJobTemplate(String jobTemplateName) throws InUseException {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(jobTemplateName), "job template name must not be null or empty");

    DropResponse resp =
        restClient.delete(
            String.format(API_METALAKES_JOB_TEMPLATES_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(jobTemplateName),
            DropResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.jobErrorHandler());
    resp.validate();

    return resp.dropped();
  }

  @Override
  public JobTemplate alterJobTemplate(String jobTemplateName, JobTemplateChange... changes)
      throws NoSuchJobTemplateException, IllegalArgumentException {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(jobTemplateName), "job template name must not be null or empty");

    List<JobTemplateUpdateRequest> updates =
        Arrays.stream(changes)
            .map(DTOConverters::toJobTemplateUpdateRequest)
            .collect(Collectors.toList());
    JobTemplateUpdatesRequest req = new JobTemplateUpdatesRequest(updates);

    JobTemplateResponse resp =
        restClient.put(
            String.format(API_METALAKES_JOB_TEMPLATES_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(jobTemplateName),
            req,
            JobTemplateResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.jobErrorHandler());
    resp.validate();

    return org.apache.gravitino.dto.util.DTOConverters.fromDTO(resp.getJobTemplate());
  }

  @Override
  public List<JobHandle> listJobs(String jobTemplateName) throws NoSuchJobTemplateException {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(jobTemplateName), "job template name must not be null or empty");

    JobListResponse resp =
        restClient.get(
            String.format(API_METALAKES_JOB_PATH, RESTUtils.encodeString(this.name())),
            ImmutableMap.of("jobTemplateName", jobTemplateName),
            JobListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.jobErrorHandler());
    resp.validate();

    return resp.getJobs().stream().map(GenericJobHandle::new).collect(Collectors.toList());
  }

  @Override
  public List<JobHandle> listJobs() {
    JobListResponse resp =
        restClient.get(
            String.format(API_METALAKES_JOB_PATH, RESTUtils.encodeString(this.name())),
            Collections.emptyMap(),
            JobListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.jobErrorHandler());
    resp.validate();

    return resp.getJobs().stream().map(GenericJobHandle::new).collect(Collectors.toList());
  }

  @Override
  public JobHandle runJob(String jobTemplateName, Map<String, String> jobConf)
      throws NoSuchJobTemplateException {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(jobTemplateName), "job template name must not be null or empty");

    JobRunRequest req = new JobRunRequest(jobTemplateName, jobConf);

    JobResponse resp =
        restClient.post(
            String.format(API_METALAKES_JOB_PATH, RESTUtils.encodeString(this.name())),
            req,
            JobResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.jobErrorHandler());

    resp.validate();
    return new GenericJobHandle(resp.getJob());
  }

  @Override
  public JobHandle getJob(String jobId) throws NoSuchJobException {
    return getJob(jobId, false);
  }

  @Override
  public JobHandle getJob(String jobId, boolean includeOutput) throws NoSuchJobException {
    Preconditions.checkArgument(StringUtils.isNotBlank(jobId), "job id must not be null or empty");

    Map<String, String> params =
        includeOutput ? ImmutableMap.of("includeOutput", "true") : Collections.emptyMap();
    JobResponse resp =
        restClient.get(
            String.format(API_METALAKES_JOB_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(jobId),
            params,
            JobResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.jobErrorHandler());
    resp.validate();

    return new GenericJobHandle(resp.getJob());
  }

  @Override
  public JobHandle cancelJob(String jobId) throws NoSuchJobException {
    Preconditions.checkArgument(StringUtils.isNotBlank(jobId), "job id must not be null or empty");

    JobResponse resp =
        restClient.post(
            String.format(API_METALAKES_JOB_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(jobId),
            null,
            JobResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.jobErrorHandler());
    resp.validate();

    return new GenericJobHandle(resp.getJob());
  }

  static class Builder extends MetalakeDTO.Builder<Builder> {
    private RESTClient restClient;

    private Builder() {
      super();
    }

    Builder withRestClient(RESTClient restClient) {
      this.restClient = restClient;
      return this;
    }

    @Override
    public GravitinoMetalake build() {
      Preconditions.checkArgument(restClient != null, "restClient must be set");
      Preconditions.checkArgument(StringUtils.isNotBlank(name), "name must not be null or empty");
      Preconditions.checkArgument(audit != null, "audit must not be null");

      return new GravitinoMetalake(name, comment, properties, audit, owner, restClient);
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }

    if (!(o instanceof GravitinoMetalake)) {
      return false;
    }

    GravitinoMetalake that = (GravitinoMetalake) o;
    return super.equals(that);
  }

  /**
   * @return the builder for creating a new instance of GravitinoMetaLake.
   */
  public static Builder builder() {
    return new Builder();
  }

  private void setPolicyEnabled(String policyName, boolean enabled) {
    PolicySetRequest req = new PolicySetRequest(enabled);

    ErrorResponse resp =
        restClient.patch(
            String.format(API_METALAKES_POLICIES_PATH, RESTUtils.encodeString(this.name()))
                + "/"
                + RESTUtils.encodeString(policyName),
            req,
            ErrorResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.policyErrorHandler());

    if (resp.getCode() == 0) {
      return;
    }

    ErrorHandlers.policyErrorHandler().accept(resp);
  }
}

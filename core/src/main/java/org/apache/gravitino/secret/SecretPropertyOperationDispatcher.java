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
package org.apache.gravitino.secret;

import java.io.IOException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import javax.ws.rs.NotSupportedException;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.OperationDispatcher;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchFilesetException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchModelException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchTopicException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.messaging.Topic;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.metalake.MetalakePropertiesMetadata;
import org.apache.gravitino.model.Model;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.ThrowableFunction;

/**
 * Dispatches secrets requests for metalake, catalog, schema, fileset, table, topic, view, and model
 * metadata objects.
 *
 * <p>Loads raw entity properties from the entity store / catalog connector, then builds plaintext
 * secrets via {@link SecretPropertyUtils#buildSecrets} (secret-manager URNs plus sensitive-named
 * inline values). Declared {@code hidden} properties alone are not recovered; see {@link
 * SecretPropertyUtils#buildSecrets}.
 */
public class SecretPropertyOperationDispatcher extends OperationDispatcher {

  /**
   * Creates a new SecretPropertyOperationDispatcher.
   *
   * @param catalogManager The CatalogManager instance.
   * @param store The EntityStore instance.
   * @param idGenerator The IdGenerator instance.
   * @param secretManager The SecretManager instance.
   */
  public SecretPropertyOperationDispatcher(
      CatalogManager catalogManager,
      EntityStore store,
      IdGenerator idGenerator,
      SecretManager secretManager) {
    super(catalogManager, store, idGenerator, secretManager);
  }

  /**
   * Returns plaintext secret properties for the given metadata object.
   *
   * <p>When {@code includeStaticCredentials} is {@code false}, static credential keys that apply to
   * this object (declared in its {@link PropertiesMetadata}, used by an enabled static {@code
   * credential-providers} entry including providers inferred by the catalog, or, for catalogs,
   * declared via {@link BaseCatalog#staticCredentialKeys()}) are omitted. Other secrets remain.
   *
   * @param identifier The entity name identifier.
   * @param entityType The entity type.
   * @param includeStaticCredentials whether to keep object-scoped static credential secrets
   * @return secret plaintext properties; never null
   */
  public Map<String, String> getSecrets(
      NameIdentifier identifier, Entity.EntityType entityType, boolean includeStaticCredentials) {
    RawPropertiesAndMetadata loaded = loadRawPropertiesAndMetadata(identifier, entityType);
    Map<String, String> secrets =
        SecretPropertyUtils.buildSecrets(secretManager, loaded.rawProperties, loaded.metadata);
    if (!includeStaticCredentials) {
      secrets =
          SecretPropertyUtils.omitStaticCredentialSecrets(
              secrets,
              loaded.metadata,
              loaded.propertiesForStaticCredentialOmit,
              loaded.additionalStaticCredentialKeys);
    }
    return secrets;
  }

  /**
   * Loads raw properties and matching properties metadata in one catalog lease when possible.
   *
   * <p>If the catalog does not expose properties metadata for the entity type ({@link
   * UnsupportedOperationException}), uses {@link FallbackPropertiesMetadata} which still registers
   * shared base / credential / cloud entries so official non-hidden keys are not fuzzy-recovered,
   * while undeclared sensitive-named keys keep fuzzy recovery.
   */
  private RawPropertiesAndMetadata loadRawPropertiesAndMetadata(
      NameIdentifier identifier, Entity.EntityType entityType) {
    switch (entityType) {
      case METALAKE:
        return new RawPropertiesAndMetadata(
            loadMetalakeRawProperties(identifier), new MetalakePropertiesMetadata());
      case CATALOG:
        return doWithCatalog(
            identifier,
            wrapper -> {
              wrapper.catalog().checkMetalakeInUse();
              // buildSecrets uses entity raw properties (URNs intact). Omit uses the effective
              // provider list so inferred static providers (e.g. s3-secret-key when
              // credential-providers is absent) are covered even if PropertiesMetadata omits
              // those keys, together with any static credential keys declared by the catalog.
              return new RawPropertiesAndMetadata(
                  wrapper.catalog().entity().getProperties(),
                  resolvePropertiesMetadata(
                      wrapper, HasPropertyMetadata::catalogPropertiesMetadata),
                  wrapper.catalog().propertiesWithCredentialProviders(),
                  resolveCatalogStaticCredentialKeys(wrapper));
            },
            NoSuchCatalogException.class);
      case SCHEMA:
        return loadSchemaRawPropertiesAndMetadata(identifier);
      case FILESET:
        return loadFilesetRawPropertiesAndMetadata(identifier);
      case TABLE:
        return loadTableRawPropertiesAndMetadata(identifier);
      case TOPIC:
        return loadTopicRawPropertiesAndMetadata(identifier);
      case VIEW:
        return loadViewRawPropertiesAndMetadata(identifier);
      case MODEL:
        return loadModelRawPropertiesAndMetadata(identifier);
      default:
        throw new NotSupportedException(
            "Doesn't support secret property operations for entity type: " + entityType);
    }
  }

  private RawPropertiesAndMetadata loadSchemaRawPropertiesAndMetadata(NameIdentifier identifier) {
    NameIdentifier catalogIdent = NameIdentifierUtil.getCatalogIdentifier(identifier);
    PropertiesMetadata metadata =
        doWithCatalog(
            catalogIdent,
            wrapper -> {
              wrapper.catalog().checkMetalakeInUse();
              return resolvePropertiesMetadata(
                  wrapper, HasPropertyMetadata::schemaPropertiesMetadata);
            },
            NoSuchCatalogException.class);
    try {
      SchemaEntity entity = store.get(identifier, Entity.EntityType.SCHEMA, SchemaEntity.class);
      return new RawPropertiesAndMetadata(
          entity.properties() == null ? Map.of() : entity.properties(), metadata);
    } catch (NoSuchEntityException e) {
      throw new NoSuchSchemaException(e, "Schema %s does not exist", identifier);
    } catch (IOException e) {
      throw new RuntimeException("Failed to load schema entity " + identifier, e);
    }
  }

  private RawPropertiesAndMetadata loadFilesetRawPropertiesAndMetadata(NameIdentifier identifier) {
    NameIdentifier catalogIdent = NameIdentifierUtil.getCatalogIdentifier(identifier);
    PropertiesMetadata metadata =
        doWithCatalog(
            catalogIdent,
            wrapper -> {
              wrapper.catalog().checkMetalakeInUse();
              return resolvePropertiesMetadata(
                  wrapper, HasPropertyMetadata::filesetPropertiesMetadata);
            },
            NoSuchCatalogException.class);
    try {
      FilesetEntity entity = store.get(identifier, Entity.EntityType.FILESET, FilesetEntity.class);
      return new RawPropertiesAndMetadata(
          entity.properties() == null ? Map.of() : entity.properties(), metadata);
    } catch (NoSuchEntityException e) {
      throw new NoSuchFilesetException(e, "Fileset %s does not exist", identifier);
    } catch (IOException e) {
      throw new RuntimeException("Failed to load fileset entity " + identifier, e);
    }
  }

  private RawPropertiesAndMetadata loadTableRawPropertiesAndMetadata(NameIdentifier identifier) {
    NameIdentifier catalogIdent = NameIdentifierUtil.getCatalogIdentifier(identifier);
    return doWithCatalog(
        catalogIdent,
        wrapper -> {
          wrapper.catalog().checkMetalakeInUse();
          // Load from the connector so we get the same raw property map that EntityCombinedTable
          // masks for API responses (including Flink connector options like flink.password).
          Table table = wrapper.doWithTableOps(ops -> ops.loadTable(identifier));
          Map<String, String> raw = table.properties() == null ? Map.of() : table.properties();
          return new RawPropertiesAndMetadata(
              raw,
              resolvePropertiesMetadata(wrapper, HasPropertyMetadata::tablePropertiesMetadata));
        },
        NoSuchCatalogException.class,
        NoSuchTableException.class);
  }

  private RawPropertiesAndMetadata loadTopicRawPropertiesAndMetadata(NameIdentifier identifier) {
    NameIdentifier catalogIdent = NameIdentifierUtil.getCatalogIdentifier(identifier);
    return doWithCatalog(
        catalogIdent,
        wrapper -> {
          wrapper.catalog().checkMetalakeInUse();
          Topic topic = wrapper.doWithTopicOps(ops -> ops.loadTopic(identifier));
          Map<String, String> raw = topic.properties() == null ? Map.of() : topic.properties();
          return new RawPropertiesAndMetadata(
              raw,
              resolvePropertiesMetadata(wrapper, HasPropertyMetadata::topicPropertiesMetadata));
        },
        NoSuchCatalogException.class,
        NoSuchTopicException.class);
  }

  private RawPropertiesAndMetadata loadViewRawPropertiesAndMetadata(NameIdentifier identifier) {
    NameIdentifier catalogIdent = NameIdentifierUtil.getCatalogIdentifier(identifier);
    return doWithCatalog(
        catalogIdent,
        wrapper -> {
          wrapper.catalog().checkMetalakeInUse();
          View view = wrapper.doWithViewOps(ops -> ops.loadView(identifier));
          Map<String, String> raw = view.properties() == null ? Map.of() : view.properties();
          // View masking uses table properties metadata elsewhere in OperationDispatcher.
          return new RawPropertiesAndMetadata(
              raw,
              resolvePropertiesMetadata(wrapper, HasPropertyMetadata::tablePropertiesMetadata));
        },
        NoSuchCatalogException.class,
        NoSuchViewException.class);
  }

  private RawPropertiesAndMetadata loadModelRawPropertiesAndMetadata(NameIdentifier identifier) {
    NameIdentifier catalogIdent = NameIdentifierUtil.getCatalogIdentifier(identifier);
    return doWithCatalog(
        catalogIdent,
        wrapper -> {
          wrapper.catalog().checkMetalakeInUse();
          Model model = wrapper.doWithModelOps(ops -> ops.getModel(identifier));
          Map<String, String> raw = model.properties() == null ? Map.of() : model.properties();
          return new RawPropertiesAndMetadata(
              raw,
              resolvePropertiesMetadata(wrapper, HasPropertyMetadata::modelPropertiesMetadata));
        },
        NoSuchCatalogException.class,
        NoSuchModelException.class);
  }

  private Map<String, String> loadMetalakeRawProperties(NameIdentifier identifier) {
    try {
      BaseMetalake entity = store.get(identifier, Entity.EntityType.METALAKE, BaseMetalake.class);
      return entity.properties() == null ? Map.of() : entity.properties();
    } catch (NoSuchEntityException e) {
      throw new NoSuchMetalakeException(e, "Metalake %s does not exist", identifier);
    } catch (IOException e) {
      throw new RuntimeException("Failed to load metalake entity " + identifier, e);
    }
  }

  /**
   * Returns properties metadata under the catalog connector classloader, or {@link
   * FallbackPropertiesMetadata#INSTANCE} when the catalog does not support it for this entity type.
   */
  static PropertiesMetadata resolvePropertiesMetadata(
      CatalogManager.CatalogWrapper wrapper,
      ThrowableFunction<HasPropertyMetadata, PropertiesMetadata> getter) {
    try {
      return wrapper.doWithPropertiesMeta(getter);
    } catch (UnsupportedOperationException e) {
      return FallbackPropertiesMetadata.INSTANCE;
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Returns catalog-declared static credential keys under the catalog connector classloader,
   * detached into a plain set.
   */
  static Set<String> resolveCatalogStaticCredentialKeys(CatalogManager.CatalogWrapper wrapper) {
    try {
      return wrapper.doWithCatalog(
          catalog -> {
            Set<String> declared = ((BaseCatalog<?>) catalog).staticCredentialKeys();
            if (declared == null || declared.isEmpty()) {
              return Set.of();
            }
            Set<String> copied = new HashSet<>();
            for (String key : declared) {
              if (StringUtils.isNotBlank(key)) {
                copied.add(key);
              }
            }
            return copied;
          });
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static final class RawPropertiesAndMetadata {
    private final Map<String, String> rawProperties;
    private final PropertiesMetadata metadata;

    /**
     * Properties used to resolve static credential keys to omit (effective providers for catalogs).
     */
    private final Map<String, String> propertiesForStaticCredentialOmit;

    /** Additional static credential keys declared by the catalog, if any. */
    private final Set<String> additionalStaticCredentialKeys;

    private RawPropertiesAndMetadata(
        @Nullable Map<String, String> rawProperties, PropertiesMetadata metadata) {
      this(rawProperties, metadata, rawProperties, Set.of());
    }

    private RawPropertiesAndMetadata(
        @Nullable Map<String, String> rawProperties,
        PropertiesMetadata metadata,
        @Nullable Map<String, String> propertiesForStaticCredentialOmit,
        @Nullable Set<String> additionalStaticCredentialKeys) {
      this.rawProperties = rawProperties == null ? Map.of() : rawProperties;
      this.metadata = metadata;
      this.propertiesForStaticCredentialOmit =
          propertiesForStaticCredentialOmit == null
              ? this.rawProperties
              : propertiesForStaticCredentialOmit;
      this.additionalStaticCredentialKeys =
          additionalStaticCredentialKeys == null ? Set.of() : additionalStaticCredentialKeys;
    }
  }
}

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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.FilesetDispatcher;
import org.apache.gravitino.catalog.hive.HiveConstants;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.BaseCatalogPropertiesMetadata;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.dto.authorization.PrivilegeDTO;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.IllegalPrivilegeException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/* The utilization class of authorization module*/
public class AuthorizationUtils {
  private static final Logger LOG = LoggerFactory.getLogger(AuthorizationUtils.class);
  private static final String FILESET_CATALOG_LOCATION = "location";
  private static final String FILESET_SCHEMA_LOCATION = "location";
  private static final String HIVE_LOCATION = "location";
  static final String USER_DOES_NOT_EXIST_MSG = "User %s does not exist in the metalake %s";
  static final String GROUP_DOES_NOT_EXIST_MSG = "Group %s does not exist in the metalake %s";
  static final String ROLE_DOES_NOT_EXIST_MSG = "Role %s does not exist in the metalake %s";

  /** Message for deleting a role that an access control policy names; takes role and metalake. */
  public static final String ROLE_IN_USE_MSG =
      "Role %s in metalake %s is referenced by access control policies; remove it from those"
          + " policies before deleting it";

  /**
   * Bidirectional map of deprecated privilege names to their new equivalents. This map is used for
   * backward compatibility when handling legacy privilege names.
   *
   * <p>When adding new deprecated privileges, simply add an entry to this BiMap rather than adding
   * more if-else conditions in the conversion methods.
   *
   * <p>This BiMap is public to allow other classes to:
   *
   * <ul>
   *   <li>Check if a privilege is deprecated: {@code DEPRECATED_PRIVILEGE_MAP.containsKey(name)}
   *   <li>Get the new equivalent: {@code DEPRECATED_PRIVILEGE_MAP.get(deprecatedName)}
   *   <li>Get the deprecated equivalent: {@code DEPRECATED_PRIVILEGE_MAP.inverse().get(newName)}
   * </ul>
   */
  @SuppressWarnings("deprecation")
  public static final ImmutableBiMap<Privilege.Name, Privilege.Name> DEPRECATED_PRIVILEGE_MAP =
      ImmutableBiMap.of(
          Privilege.Name.CREATE_MODEL, Privilege.Name.REGISTER_MODEL,
          Privilege.Name.CREATE_MODEL_VERSION, Privilege.Name.LINK_MODEL_VERSION);

  private static final Set<MetadataObject.Type> SKIP_APPLY_TYPES =
      Sets.newHashSet(
          MetadataObject.Type.ROLE,
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.JOB,
          MetadataObject.Type.JOB_TEMPLATE,
          MetadataObject.Type.TAG,
          MetadataObject.Type.DOMAIN,
          MetadataObject.Type.ONTOLOGY,
          MetadataObject.Type.POLICY,
          MetadataObject.Type.VIEW,
          // Semantic models live only in Gravitino, underlying connectors know nothing about
          // them, so there is no privilege to push down to an authorization plugin.
          MetadataObject.Type.SEMANTIC_MODEL);

  private static final Set<Privilege.Name> FILESET_PRIVILEGES =
      Sets.immutableEnumSet(
          Privilege.Name.CREATE_FILESET, Privilege.Name.WRITE_FILESET, Privilege.Name.READ_FILESET);
  private static final Set<Privilege.Name> TABLE_PRIVILEGES =
      Sets.immutableEnumSet(
          Privilege.Name.CREATE_TABLE,
          Privilege.Name.MODIFY_TABLE,
          Privilege.Name.SELECT_TABLE,
          Privilege.Name.PROBE_TABLE_LIKE);
  private static final Set<Privilege.Name> TOPIC_PRIVILEGES =
      Sets.immutableEnumSet(
          Privilege.Name.CREATE_TOPIC, Privilege.Name.PRODUCE_TOPIC, Privilege.Name.CONSUME_TOPIC);

  private static final Set<Privilege.Name> MODEL_PRIVILEGES =
      Sets.immutableEnumSet(
          Privilege.Name.REGISTER_MODEL,
          Privilege.Name.USE_MODEL,
          Privilege.Name.LINK_MODEL_VERSION);

  private static final Set<Privilege.Name> SEMANTIC_MODEL_PRIVILEGES =
      Sets.immutableEnumSet(
          Privilege.Name.CREATE_SEMANTIC_MODEL,
          Privilege.Name.USE_SEMANTIC_MODEL,
          Privilege.Name.MODIFY_SEMANTIC_MODEL);

  private static final Set<Privilege.Name> SKIP_APPLY_PRIVILEGES =
      Sets.immutableEnumSet(
          Privilege.Name.CREATE_SEMANTIC_MODEL,
          Privilege.Name.USE_SEMANTIC_MODEL,
          Privilege.Name.MODIFY_SEMANTIC_MODEL,
          Privilege.Name.MANAGE_DOMAIN,
          Privilege.Name.USE_DOMAIN,
          Privilege.Name.CREATE_ONTOLOGY,
          Privilege.Name.USE_ONTOLOGY,
          Privilege.Name.MODIFY_ONTOLOGY);

  private AuthorizationUtils() {}

  public static void checkCurrentUser(String metalake, String user) {
    checkCurrentUser(metalake, user, new AuthorizationRequestContext());
  }

  public static void checkCurrentUser(
      String metalake, String user, AuthorizationRequestContext requestContext) {
    GravitinoAuthorizer authorizer = GravitinoEnv.getInstance().gravitinoAuthorizer();
    if (authorizer != null && !authorizer.isMetalakeUser(metalake, requestContext)) {
      throw new ForbiddenException("%s", metalakeMembershipFailureMessage(metalake, user));
    }
  }

  /**
   * Returns a membership error that does not disclose whether the metalake exists.
   *
   * @param metalake The metalake name.
   * @param user The current user name.
   * @return A neutral membership error message.
   */
  public static String metalakeMembershipFailureMessage(String metalake, String user) {
    return String.format(
        "Current user %s is not a member of metalake %s, or the metalake does not exist",
        user, metalake);
  }

  public static NameIdentifier ofRole(String metalake, String role) {
    return NameIdentifier.of(
        metalake, Entity.SYSTEM_CATALOG_RESERVED_NAME, Entity.ROLE_SCHEMA_NAME, role);
  }

  public static NameIdentifier ofGroup(String metalake, String group) {
    return NameIdentifier.of(
        metalake, Entity.SYSTEM_CATALOG_RESERVED_NAME, Entity.GROUP_SCHEMA_NAME, group);
  }

  public static NameIdentifier ofUser(String metalake, String user) {
    return NameIdentifier.of(
        metalake, Entity.SYSTEM_CATALOG_RESERVED_NAME, Entity.USER_SCHEMA_NAME, user);
  }

  public static Namespace ofRoleNamespace(String metalake) {
    return Namespace.of(metalake, Entity.SYSTEM_CATALOG_RESERVED_NAME, Entity.ROLE_SCHEMA_NAME);
  }

  public static Namespace ofGroupNamespace(String metalake) {
    return Namespace.of(metalake, Entity.SYSTEM_CATALOG_RESERVED_NAME, Entity.GROUP_SCHEMA_NAME);
  }

  public static Namespace ofUserNamespace(String metalake) {
    return Namespace.of(metalake, Entity.SYSTEM_CATALOG_RESERVED_NAME, Entity.USER_SCHEMA_NAME);
  }

  public static void checkUser(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "User identifier must not be null");
    checkUserNamespace(ident.namespace());
  }

  public static void checkGroup(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Group identifier must not be null");
    checkGroupNamespace(ident.namespace());
  }

  public static void checkRole(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Role identifier must not be null");
    checkRoleNamespace(ident.namespace());
  }

  public static void checkUserNamespace(Namespace namespace) {
    Namespace.check(
        namespace != null && namespace.length() == 3,
        "User namespace must have 3 levels, the input namespace is %s",
        namespace);
  }

  public static void checkGroupNamespace(Namespace namespace) {
    Namespace.check(
        namespace != null && namespace.length() == 3,
        "Group namespace must have 3 levels, the input namespace is %s",
        namespace);
  }

  public static void checkRoleNamespace(Namespace namespace) {
    Namespace.check(
        namespace != null && namespace.length() == 3,
        "Role namespace must have 3 levels, the input namespace is %s",
        namespace);
  }

  // Every catalog has one authorization plugin, we should avoid calling
  // underlying authorization repeatedly. So we use a set to record which
  // catalog has been called the authorization plugin.
  public static void callAuthorizationPluginForSecurableObjects(
      String metalake,
      List<SecurableObject> securableObjects,
      BiConsumer<AuthorizationPlugin, String> consumer) {
    Set<String> catalogsAlreadySet = Sets.newHashSet();
    CatalogManager catalogManager = GravitinoEnv.getInstance().catalogManager();
    for (SecurableObject securableObject : securableObjects) {
      List<Privilege> privileges = connectorPrivileges(securableObject);
      if (privileges.isEmpty()) {
        continue;
      }
      securableObject =
          SecurableObjects.parse(securableObject.fullName(), securableObject.type(), privileges);
      if (needApplyAuthorizationPluginAllCatalogs(securableObject)) {
        NameIdentifier[] catalogs = catalogManager.listCatalogs(Namespace.of(metalake));
        for (NameIdentifier catalog : catalogs) {
          callAuthorizationPluginImpl(consumer, catalogManager, catalog);
        }

      } else if (needApplyAuthorization(securableObject.type())) {
        NameIdentifier catalogIdent =
            NameIdentifierUtil.getCatalogIdentifier(
                MetadataObjectUtil.toEntityIdent(metalake, securableObject));
        if (catalogsAlreadySet.add(catalogIdent.name())) {
          callAuthorizationPluginImpl(consumer, catalogManager, catalogIdent);
        }
      }
    }
  }

  public static void callAuthorizationPluginForMetadataObject(
      String metalake, MetadataObject metadataObject, Consumer<AuthorizationPlugin> consumer) {
    CatalogManager catalogManager = GravitinoEnv.getInstance().catalogManager();
    List<NameIdentifier> catalogIdents =
        getMetadataObjectCatalogs(catalogManager, metalake, metadataObject);
    for (NameIdentifier catalogIdent : catalogIdents) {
      callAuthorizationPluginImpl(consumer, catalogManager, catalogIdent);
    }
  }

  public static void callAuthorizationPluginForMetalake(
      String metalake, Consumer<AuthorizationPlugin> consumer) {
    CatalogManager catalogManager = GravitinoEnv.getInstance().catalogManager();
    if (catalogManager == null) {
      return;
    }
    NameIdentifier[] catalogIdents = catalogManager.listCatalogs(Namespace.of(metalake));
    if (catalogIdents == null) {
      return;
    }
    org.apache.gravitino.EntityStore store = GravitinoEnv.getInstance().entityStore();
    for (NameIdentifier catalogIdent : catalogIdents) {
      if (store != null && !isCatalogInUseInStore(store, catalogIdent)) {
        continue;
      }
      catalogManager.doWithCatalog(
          catalogIdent,
          catalog -> {
            if (catalog.entity() != null && (!catalog.metalakeInUse() || !catalog.catalogInUse())) {
              return null;
            }
            AuthorizationPlugin authorizationPlugin = catalog.getAuthorizationPlugin();
            if (authorizationPlugin != null) {
              consumer.accept(authorizationPlugin);
            }
            return null;
          });
    }
  }

  public static boolean isMetalakeInUse(NameIdentifier catalogIdent) {
    org.apache.gravitino.EntityStore store = GravitinoEnv.getInstance().entityStore();
    if (store == null) {
      return true;
    }
    try {
      CatalogEntity catalogEntity =
          store.get(catalogIdent, Entity.EntityType.CATALOG, CatalogEntity.class);
      if (catalogEntity.getProperties() == null) {
        return true;
      }
      return Boolean.parseBoolean(
          catalogEntity
              .getProperties()
              .getOrDefault(BaseCatalogPropertiesMetadata.PROPERTY_METALAKE_IN_USE, "true"));
    } catch (NoSuchEntityException e) {
      return true;
    } catch (Exception e) {
      LOG.warn("Failed to inspect metalake in-use state for {}", catalogIdent, e);
      return true;
    }
  }

  public static boolean isCatalogInUse(NameIdentifier catalogIdent) {
    org.apache.gravitino.EntityStore store = GravitinoEnv.getInstance().entityStore();
    if (store == null) {
      return false;
    }
    try {
      CatalogEntity catalogEntity =
          store.get(catalogIdent, Entity.EntityType.CATALOG, CatalogEntity.class);
      if (catalogEntity.getProperties() == null) {
        return true;
      }
      return Boolean.parseBoolean(
          catalogEntity.getProperties().getOrDefault(Catalog.PROPERTY_IN_USE, "true"));
    } catch (Exception e) {
      return false;
    }
  }

  private static boolean isCatalogInUseInStore(
      org.apache.gravitino.EntityStore store, NameIdentifier catalogIdent) {
    try {
      CatalogEntity catalogEntity =
          store.get(catalogIdent, Entity.EntityType.CATALOG, CatalogEntity.class);
      if (catalogEntity.getProperties() == null) {
        return true;
      }
      boolean catalogInUse =
          Boolean.parseBoolean(
              catalogEntity.getProperties().getOrDefault(Catalog.PROPERTY_IN_USE, "true"));
      boolean metalakeInUse =
          Boolean.parseBoolean(
              catalogEntity
                  .getProperties()
                  .getOrDefault(BaseCatalogPropertiesMetadata.PROPERTY_METALAKE_IN_USE, "true"));
      return catalogInUse && metalakeInUse;
    } catch (NoSuchEntityException e) {
      return true;
    } catch (Exception e) {
      LOG.warn("Failed to inspect catalog in-use state for {}", catalogIdent, e);
      return true;
    }
  }

  public static boolean needApplyAuthorizationPluginAllCatalogs(SecurableObject securableObject) {
    if (securableObject.type() == MetadataObject.Type.METALAKE) {
      List<Privilege> privileges = securableObject.privileges();
      for (Privilege privilege : privileges) {
        if (!SKIP_APPLY_PRIVILEGES.contains(privilege.name())
            && privilege.canBindTo(MetadataObject.Type.CATALOG)) {
          return true;
        }
      }
    }
    return false;
  }

  public static void checkDuplicatedNamePrivilege(Collection<Privilege> privileges) {
    Set<Privilege.Name> privilegeNameSet = Sets.newHashSet();
    for (Privilege privilege : privileges) {
      Privilege.Name replacePrivilegeName = replaceLegacyPrivilegeName(privilege.name());
      if (privilegeNameSet.contains(replacePrivilegeName)) {
        throw new IllegalPrivilegeException(
            "Doesn't support duplicated privilege name %s with different condition",
            privilege.name());
      }
      privilegeNameSet.add(replacePrivilegeName);
    }
  }

  @SuppressWarnings("deprecation")
  public static Privilege.Name replaceLegacyPrivilegeName(Privilege.Name privilegeName) {
    return DEPRECATED_PRIVILEGE_MAP.getOrDefault(privilegeName, privilegeName);
  }

  public static Privilege replaceLegacyPrivilege(
      Privilege.Name privilege, Privilege.Condition condition) {
    Privilege.Name replacedPrivilegeName = replaceLegacyPrivilegeName(privilege);
    if (condition == Privilege.Condition.ALLOW) {
      return Privileges.allow(replacedPrivilegeName);
    } else {
      return Privileges.deny(replacedPrivilegeName);
    }
  }

  public static Privilege getLegacyPrivilege(
      Privilege.Name privilegeName, Privilege.Condition condition) {
    Privilege.Name legacyPrivilegeName = DEPRECATED_PRIVILEGE_MAP.inverse().get(privilegeName);
    if (legacyPrivilegeName == null) {
      throw new UnsupportedOperationException(
          "The privilege " + privilegeName + " is not a legacy privilege");
    }
    if (condition == Privilege.Condition.ALLOW) {
      return Privileges.allow(legacyPrivilegeName);
    } else {
      return Privileges.deny(legacyPrivilegeName);
    }
  }

  public static void checkPrivilege(
      PrivilegeDTO privilegeDTO, MetadataObject object, String metalake) {
    Privilege privilege = DTOConverters.fromPrivilegeDTO(privilegeDTO);

    if (!privilege.canBindTo(object.type())) {
      throw new IllegalPrivilegeException(
          "Securable object %s type %s don't support binding privilege %s",
          object.fullName(), object.type(), privilege);
    }

    if (object.type() == MetadataObject.Type.CATALOG
        || object.type() == MetadataObject.Type.SCHEMA) {
      NameIdentifier identifier = MetadataObjectUtil.toEntityIdent(metalake, object);
      NameIdentifier catalogIdent = NameIdentifierUtil.getCatalogIdentifier(identifier);
      try {
        if (FILESET_PRIVILEGES.contains(privilege.name())) {
          checkCatalogType(catalogIdent, Catalog.Type.FILESET, privilege);
        }

        if (TABLE_PRIVILEGES.contains(privilege.name())) {
          checkCatalogType(catalogIdent, Catalog.Type.RELATIONAL, privilege);
        }

        if (TOPIC_PRIVILEGES.contains(privilege.name())) {
          checkCatalogType(catalogIdent, Catalog.Type.MESSAGING, privilege);
        }

        if (MODEL_PRIVILEGES.contains(privilege.name())) {
          checkCatalogType(catalogIdent, Catalog.Type.MODEL, privilege);
        }

        if (SEMANTIC_MODEL_PRIVILEGES.contains(privilege.name())) {
          checkCatalogType(catalogIdent, Catalog.Type.RELATIONAL, privilege);
        }
      } catch (NoSuchCatalogException ne) {
        throw new NoSuchMetadataObjectException(
            "Securable object %s doesn't exist", object.fullName());
      }
    }
  }

  public static void authorizationPluginRemovePrivileges(
      NameIdentifier ident, Entity.EntityType type, List<String> locations) {
    // If we enable authorization, we should remove the privileges about the entity in the
    // authorization plugin.
    if (GravitinoEnv.getInstance().internalAccessControlDispatcher() != null) {
      notifyEntityNameIdMappingChange(ident, type);
      MetadataObject metadataObject = NameIdentifierUtil.toMetadataObjectForRead(ident, type);
      String metalake =
          type == Entity.EntityType.METALAKE ? ident.name() : ident.namespace().level(0);

      MetadataObjectChange removeObject = MetadataObjectChange.remove(metadataObject, locations);
      callAuthorizationPluginForMetadataObject(
          metalake,
          metadataObject,
          authorizationPlugin -> {
            authorizationPlugin.onMetadataUpdated(removeObject);
          });
    }
  }

  /**
   * Removes catalog privileges using the live catalog's name while its operation lease is held.
   *
   * @param catalogIdent the identifier used to load the catalog
   * @param locations the catalog storage locations
   */
  public static void removeCatalogPrivileges(NameIdentifier catalogIdent, List<String> locations) {
    callAuthorizationPluginImpl(
        (authorizationPlugin, catalogName) ->
            removeCatalogPrivileges(authorizationPlugin, catalogName, locations),
        GravitinoEnv.getInstance().catalogManager(),
        catalogIdent);
  }

  /**
   * Removes catalog privileges directly from an already-leased live {@link BaseCatalog} instance.
   *
   * @param catalog the leased catalog whose authorization plugin should be notified
   * @param locations the catalog storage locations
   */
  public static void removeCatalogPrivileges(BaseCatalog<?> catalog, List<String> locations) {
    if (catalog == null) {
      return;
    }
    AuthorizationPlugin authorizationPlugin = catalog.getAuthorizationPlugin();
    if (authorizationPlugin != null) {
      removeCatalogPrivileges(authorizationPlugin, catalog.name(), locations);
    }
  }

  private static void removeCatalogPrivileges(
      AuthorizationPlugin authorizationPlugin, String catalogName, List<String> locations) {
    MetadataObject metadataObject =
        MetadataObjects.of(null, catalogName, MetadataObject.Type.CATALOG);
    authorizationPlugin.onMetadataUpdated(MetadataObjectChange.remove(metadataObject, locations));
  }

  public static void authorizationPluginRenamePrivileges(
      NameIdentifier ident, Entity.EntityType type, String newName) {
    authorizationPluginRenamePrivileges(ident, type, newName, null);
  }

  public static void authorizationPluginRenamePrivileges(
      NameIdentifier ident, Entity.EntityType type, String newName, List<String> locations) {
    authorizationPluginRenamePrivileges(
        ident, type, NameIdentifier.of(ident.namespace(), newName), locations);
  }

  /**
   * Renames the privileges of an entity in the authorization plugins, when the new identifier may
   * be under a different parent, e.g. a table moved to another schema.
   *
   * @param ident the identifier of the entity before the rename
   * @param type the entity type
   * @param newIdent the identifier of the entity after the rename
   * @param locations the storage locations of the entity, or {@code null}
   */
  public static void authorizationPluginRenamePrivileges(
      NameIdentifier ident,
      Entity.EntityType type,
      NameIdentifier newIdent,
      List<String> locations) {
    // If we enable authorization, we should rename the privileges about the entity in the
    // authorization plugin.
    if (GravitinoEnv.getInstance().internalAccessControlDispatcher() != null) {
      notifyEntityNameIdMappingChange(ident, type);
      MetadataObject oldMetadataObject = NameIdentifierUtil.toMetadataObjectForRead(ident, type);
      MetadataObject newMetadataObject = NameIdentifierUtil.toMetadataObject(newIdent, type);

      MetadataObjectChange renameChange =
          MetadataObjectChange.rename(oldMetadataObject, newMetadataObject, locations);

      String metalake =
          type == Entity.EntityType.METALAKE ? newIdent.name() : ident.namespace().level(0);

      // For a renamed catalog, we should pass the new name catalog, otherwise we can't find the
      // catalog in the entity store
      callAuthorizationPluginForMetadataObject(
          metalake,
          newMetadataObject,
          authorizationPlugin -> {
            authorizationPlugin.onMetadataUpdated(renameChange);
          });
    }
  }

  /**
   * Notifies the built-in authorizer that an entity name may now resolve to a different ID.
   *
   * <p>This does not push a metadata change to the catalog authorization plugin. Use it when only
   * Gravitino's local authorization caches support the entity type.
   *
   * @param ident the entity identifier whose mapping changed
   * @param type the entity type
   */
  public static void notifyEntityNameIdMappingChange(NameIdentifier ident, Entity.EntityType type) {
    GravitinoAuthorizer gravitinoAuthorizer = GravitinoEnv.getInstance().gravitinoAuthorizer();
    if (gravitinoAuthorizer == null) {
      return;
    }
    String metalake =
        type == Entity.EntityType.METALAKE ? ident.name() : ident.namespace().level(0);
    try {
      gravitinoAuthorizer.handleEntityNameIdMappingChange(metalake, ident, type);
    } catch (RuntimeException e) {
      LOG.warn("Failed to notify entity name-id mapping change for {}", ident, e);
    }
  }

  public static Role filterSecurableObjects(
      RoleEntity role, String metalakeName, String catalogName) {
    List<SecurableObject> securableObjects = role.securableObjects();
    List<SecurableObject> filteredSecurableObjects = Lists.newArrayList();
    for (SecurableObject securableObject : securableObjects) {
      List<Privilege> privileges = connectorPrivileges(securableObject);
      if (privileges.isEmpty()) {
        continue;
      }
      securableObject =
          SecurableObjects.parse(securableObject.fullName(), securableObject.type(), privileges);
      NameIdentifier identifier = MetadataObjectUtil.toEntityIdent(metalakeName, securableObject);
      if (securableObject.type() == MetadataObject.Type.METALAKE) {
        filteredSecurableObjects.add(securableObject);
      } else {
        NameIdentifier catalogIdent = NameIdentifierUtil.getCatalogIdentifier(identifier);

        if (catalogIdent.name().equals(catalogName)) {
          filteredSecurableObjects.add(securableObject);
        }
      }
    }

    return RoleEntity.builder()
        .withId(role.id())
        .withName(role.name())
        .withAuditInfo(role.auditInfo())
        .withNamespace(role.namespace())
        .withSecurableObjects(filteredSecurableObjects)
        .withProperties(role.properties())
        .build();
  }

  // Compare connector-visible states so Gravitino-only changes stay out of callbacks and role
  // snapshots.
  static void notifyRolePrivilegesUpdated(
      String metalake,
      RoleEntity role,
      @Nullable SecurableObject before,
      @Nullable SecurableObject after) {
    SecurableObject previous = connectorSecurableObject(before);
    SecurableObject next = connectorSecurableObject(after);
    if (previous == null && next == null) {
      return;
    }
    RoleChange change;
    if (previous == null) {
      change = RoleChange.addSecurableObject(role.name(), next);
    } else if (next == null) {
      change = RoleChange.removeSecurableObject(role.name(), previous);
    } else {
      if (Sets.newHashSet(previous.privileges()).equals(Sets.newHashSet(next.privileges()))) {
        return;
      }
      change = RoleChange.updateSecurableObject(role.name(), previous, next);
    }
    // Include the previous privileges when selecting catalogs, so removing the last inherited
    // connector privilege still reaches the plugin that received it.
    SecurableObject target = next == null ? previous : next;
    Set<Privilege> affectedPrivileges = Sets.newHashSet(target.privileges());
    if (previous != null) {
      affectedPrivileges.addAll(previous.privileges());
    }
    callAuthorizationPluginForSecurableObjects(
        metalake,
        List.of(
            SecurableObjects.parse(
                target.fullName(), target.type(), Lists.newArrayList(affectedPrivileges))),
        (plugin, catalog) ->
            plugin.onRoleUpdated(filterSecurableObjects(role, metalake, catalog), change));
  }

  @Nullable
  private static SecurableObject connectorSecurableObject(@Nullable SecurableObject object) {
    if (object == null) {
      return null;
    }
    List<Privilege> privileges = connectorPrivileges(object);
    return privileges.isEmpty()
        ? null
        : SecurableObjects.parse(object.fullName(), object.type(), privileges);
  }

  private static List<Privilege> connectorPrivileges(SecurableObject object) {
    if (object.type() != MetadataObject.Type.METALAKE && SKIP_APPLY_TYPES.contains(object.type())) {
      return List.of();
    }
    return object.privileges().stream()
        .filter(privilege -> !SKIP_APPLY_PRIVILEGES.contains(privilege.name()))
        .collect(Collectors.toList());
  }

  private static boolean needApplyAuthorizationPluginAllCatalogs(MetadataObject.Type type) {
    return type == MetadataObject.Type.METALAKE;
  }

  private static boolean needApplyAuthorization(MetadataObject.Type type) {
    return !SKIP_APPLY_TYPES.contains(type);
  }

  private static void callAuthorizationPluginImpl(
      BiConsumer<AuthorizationPlugin, String> consumer,
      CatalogManager catalogManager,
      NameIdentifier catalogIdent) {
    catalogManager.doWithCatalog(
        catalogIdent,
        catalog -> {
          AuthorizationPlugin authorizationPlugin = catalog.getAuthorizationPlugin();
          if (authorizationPlugin != null) {
            consumer.accept(authorizationPlugin, catalog.name());
          }
          return null;
        });
  }

  private static void callAuthorizationPluginImpl(
      Consumer<AuthorizationPlugin> consumer,
      CatalogManager catalogManager,
      NameIdentifier catalogIdent) {
    callAuthorizationPluginImpl(
        (authorizationPlugin, catalogName) -> consumer.accept(authorizationPlugin),
        catalogManager,
        catalogIdent);
  }

  private static void checkCatalogType(
      NameIdentifier catalogIdent, Catalog.Type type, Privilege privilege) {
    Catalog catalog =
        GravitinoEnv.getInstance().internalCatalogDispatcher().loadCatalog(catalogIdent);
    if (catalog.type() != type) {
      throw new IllegalPrivilegeException(
          "Catalog %s type %s doesn't support privilege %s",
          catalogIdent, catalog.type(), privilege);
    }
  }

  private static List<NameIdentifier> getMetadataObjectCatalogs(
      CatalogManager catalogManager, String metalake, MetadataObject metadataObject) {
    if (needApplyAuthorizationPluginAllCatalogs(metadataObject.type())) {
      return Arrays.asList(catalogManager.listCatalogs(Namespace.of(metalake)));
    }

    if (needApplyAuthorization(metadataObject.type())) {
      return Collections.singletonList(
          NameIdentifierUtil.getCatalogIdentifier(
              MetadataObjectUtil.toEntityIdent(metalake, metadataObject)));
    }

    return Collections.emptyList();
  }

  // The Hive default schema location is Hive warehouse directory
  private static String getHiveDefaultLocation(String metalakeName, String catalogName) {
    NameIdentifier defaultSchemaIdent =
        NameIdentifier.of(metalakeName, catalogName, "default" /*Hive default schema*/);
    Schema schema =
        GravitinoEnv.getInstance().internalSchemaDispatcher().loadSchema(defaultSchemaIdent);
    if (schema.properties().containsKey(HiveConstants.LOCATION)) {
      String defaultSchemaLocation = schema.properties().get(HiveConstants.LOCATION);
      if (defaultSchemaLocation != null && !defaultSchemaLocation.isEmpty()) {
        return defaultSchemaLocation;
      } else {
        LOG.warn("Schema {} location is not found", defaultSchemaIdent);
      }
    }

    return null;
  }

  public static List<String> getMetadataObjectLocation(
      NameIdentifier ident, Entity.EntityType type) {
    List<String> locations = new ArrayList<>();

    // If we don't enable authorization, the location should return empty collection.
    if (GravitinoEnv.getInstance().internalAccessControlDispatcher() == null) {
      return locations;
    }

    try {
      switch (type) {
        case METALAKE:
          break;
        case CATALOG:
          {
            Catalog catalogObj =
                GravitinoEnv.getInstance().internalCatalogDispatcher().loadCatalog(ident);
            if (catalogObj.provider().equals("hive")) {
              // The Hive default schema location is Hive warehouse directory
              String defaultSchemaLocation =
                  getHiveDefaultLocation(ident.namespace().level(0), ident.name());
              if (defaultSchemaLocation != null && !defaultSchemaLocation.isEmpty()) {
                locations.add(defaultSchemaLocation);
              }
            }
          }
          break;
        case SCHEMA:
          Catalog catalogObj =
              GravitinoEnv.getInstance()
                  .internalCatalogDispatcher()
                  .loadCatalog(
                      NameIdentifier.of(ident.namespace().level(0), ident.namespace().level(1)));
          Schema schema = GravitinoEnv.getInstance().internalSchemaDispatcher().loadSchema(ident);

          switch (catalogObj.type()) {
            case RELATIONAL:
              if ("hive".equals(catalogObj.provider())
                  && schema.properties().containsKey(HIVE_LOCATION)) {
                String schemaLocation = schema.properties().get(HIVE_LOCATION);
                if (StringUtils.isNotBlank(schemaLocation)) {
                  locations.add(schemaLocation);
                } else {
                  LOG.warn("Schema {} location is not found", ident);
                }
              }
              break;

            case FILESET:
              if ("fileset".equals(catalogObj.provider())) {
                String schemaLocation =
                    schema.properties() == null
                        ? null
                        : schema.properties().get(FILESET_SCHEMA_LOCATION);
                if (StringUtils.isNotBlank(schemaLocation)) {
                  locations.add(schemaLocation);
                } else if (catalogObj.properties() != null
                    && catalogObj.properties().containsKey(FILESET_CATALOG_LOCATION)) {
                  String catalogLocation = catalogObj.properties().get(FILESET_CATALOG_LOCATION);
                  if (StringUtils.isNotBlank(catalogLocation)) {
                    schemaLocation = catalogLocation + "/" + schema.name();
                    locations.add(schemaLocation);
                  }
                } else {
                  LOG.warn("Schema {} location is not found", ident);
                }
              }
              break;

            default:
              LOG.warn("Unsupported catalog type {}", catalogObj.type());
              break;
          }
          break;

        case TABLE:
          {
            catalogObj =
                GravitinoEnv.getInstance()
                    .internalCatalogDispatcher()
                    .loadCatalog(
                        NameIdentifier.of(ident.namespace().level(0), ident.namespace().level(1)));
            if (catalogObj.provider().equals("hive")) {
              Table table = GravitinoEnv.getInstance().internalTableDispatcher().loadTable(ident);
              if (table.properties().containsKey(HiveConstants.LOCATION)) {
                String tableLocation = table.properties().get(HiveConstants.LOCATION);
                if (StringUtils.isNotBlank(tableLocation)) {
                  locations.add(tableLocation);
                } else {
                  LOG.warn("Table {} location is not found", ident);
                }
              }
            }
          }
          break;
        case FILESET:
          FilesetDispatcher filesetDispatcher =
              GravitinoEnv.getInstance().internalFilesetDispatcher();
          Fileset fileset = filesetDispatcher.loadFileset(ident);
          Preconditions.checkArgument(
              fileset != null, String.format("Fileset %s is not found", ident));
          String filesetLocation = fileset.storageLocation();
          Preconditions.checkArgument(
              filesetLocation != null, String.format("Fileset %s location is not found", ident));
          locations.add(filesetLocation);
          break;
        case TOPIC:
          // Topic doesn't have locations now.
          break;
        default:
          throw new AuthorizationPluginException(
              "Failed to get location paths for metadata object %s type %s", ident, type);
      }
    } catch (Exception e) {
      LOG.warn("Failed to get location paths for metadata object {} type {}", ident, type, e);
    }

    return locations;
  }
}

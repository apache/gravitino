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
package org.apache.gravitino.catalog;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import org.apache.gravitino.Audit;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.connector.MaskAndOmitKeys;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.SupportsPartitions;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.secret.SecretPropertyUtils;
import org.apache.gravitino.secret.SecretUrn;

/**
 * A Table class to represent a table metadata object that combines the metadata both from {@link
 * Table} and {@link TableEntity}.
 */
public final class EntityCombinedTable implements Table {

  private final Table table;

  private final TableEntity tableEntity;

  // Editable hidden/secret keys are masked; reserved+hidden keys are omitted.
  private Set<String> keysToMask = Collections.emptySet();

  private Set<String> keysToOmit = Collections.emptySet();

  // Field "imported" is used to indicate whether the entity has been imported to Gravitino
  // managed storage backend. If "imported" is true, it means that storage backend have stored
  // the correct entity. Otherwise, we should import the external entity to the storage backend.
  // This is used for tag/access control related purposes, only the imported entities have the
  // unique id, and based on this id, we can label and control the access to the entities.
  private boolean imported;

  private ExternalTableIdentity identity = ExternalTableIdentity.NONE;

  // Present only when this create request inserted the metadata object. Loading an existing table
  // (including EXIST_OK) must never make its caller the owner, even if that table has no owner.
  private OptionalLong createdTableId = OptionalLong.empty();

  // The columns to report instead of the catalog's, set only when the catalog reports none.
  private Column[] columnsOverride;

  private EntityCombinedTable(Table table, TableEntity tableEntity) {
    this.table = table;
    this.tableEntity = tableEntity;
    this.imported = false;
  }

  public static EntityCombinedTable of(Table table, TableEntity tableEntity) {
    return new EntityCombinedTable(table, tableEntity);
  }

  public static EntityCombinedTable of(Table table) {
    return new EntityCombinedTable(table, null);
  }

  public EntityCombinedTable withHiddenProperties(MaskAndOmitKeys keys) {
    MaskAndOmitKeys classification = keys == null ? MaskAndOmitKeys.empty() : keys;
    this.keysToMask = classification.keysToMask();
    this.keysToOmit = classification.keysToOmit();
    return this;
  }

  /**
   * Reports the given columns instead of the catalog table's. Used when the catalog returns a table
   * without a column list and the stored columns stand in for it.
   *
   * @param columns The columns to report.
   * @return This EntityCombinedTable.
   */
  EntityCombinedTable withColumns(Column[] columns) {
    this.columnsOverride = columns;
    return this;
  }

  EntityCombinedTable withIdentity(ExternalTableIdentity identity) {
    this.identity = identity;
    return this;
  }

  ExternalTableIdentity identity() {
    return identity;
  }

  public EntityCombinedTable withImported(boolean imported) {
    this.imported = imported;
    return this;
  }

  EntityCombinedTable withCreatedTableId(long id) {
    this.createdTableId = OptionalLong.of(id);
    return this;
  }

  /**
   * Returns the ID inserted by this create request, or empty for an existing table or a read. This
   * server-internal outcome is not a table property and is not serialized to clients.
   *
   * @return the newly created metadata object's ID, if this request created it
   */
  public OptionalLong createdTableId() {
    return createdTableId;
  }

  MaskAndOmitKeys hiddenProperties() {
    return MaskAndOmitKeys.of(keysToMask, keysToOmit);
  }

  @Override
  public String name() {
    return table.name();
  }

  @Override
  public String comment() {
    return table.comment();
  }

  @Override
  public Column[] columns() {
    return columnsOverride != null ? columnsOverride : table.columns();
  }

  @Override
  public Map<String, String> properties() {
    return HiddenPropertyMaskUtils.maskHiddenProperties(table.properties(), keysToMask, keysToOmit);
  }

  /**
   * Resolves selected masked properties from this table snapshot without reloading the table. The
   * caller must authorize secret access before invoking this server-internal method.
   *
   * @param secretManager the manager used to resolve secret references
   * @param prefix property key prefix to resolve
   * @param includeStaticCredentials whether to include static credential properties
   * @return the resolved properties matching the prefix
   */
  public Map<String, String> resolveMaskedProperties(
      SecretManager secretManager, String prefix, boolean includeStaticCredentials) {
    Map<String, String> raw = table.properties();
    if (raw == null || raw.isEmpty()) {
      return Map.of();
    }
    Map<String, String> selected = new HashMap<>();
    for (String key : keysToMask) {
      if (key.startsWith(prefix) && !keysToOmit.contains(key) && raw.get(key) != null) {
        selected.put(key, raw.get(key));
      }
    }
    if (!includeStaticCredentials) {
      selected = SecretPropertyUtils.omitStaticCredentialSecrets(selected, null, raw);
    }
    Map<String, String> resolved = new HashMap<>();
    selected.forEach(
        (key, value) ->
            resolved.put(
                key,
                SecretPropertyUtils.isSecretProperty(key, value)
                    ? secretManager.readSecret(SecretUrn.parse(value))
                    : value));
    return resolved;
  }

  @Override
  public SupportsPartitions supportPartitions() throws UnsupportedOperationException {
    return table.supportPartitions();
  }

  @Override
  public Transform[] partitioning() {
    return table.partitioning();
  }

  @Override
  public SortOrder[] sortOrder() {
    return table.sortOrder();
  }

  @Override
  public Distribution distribution() {
    return table.distribution();
  }

  @Override
  public Index[] index() {
    return table.index();
  }

  public boolean imported() {
    return imported;
  }

  public Table tableFromCatalog() {
    return table;
  }

  public TableEntity tableFromGravitino() {
    return tableEntity;
  }

  @Override
  public Audit auditInfo() {
    AuditInfo mergedAudit =
        AuditInfo.builder()
            .withCreator(table.auditInfo().creator())
            .withCreateTime(table.auditInfo().createTime())
            .withLastModifier(table.auditInfo().lastModifier())
            .withLastModifiedTime(table.auditInfo().lastModifiedTime())
            .build();

    return tableEntity == null
        ? table.auditInfo()
        : mergedAudit.merge(tableEntity.auditInfo(), true /* overwrite */);
  }

  StringIdentifier stringIdentifier() {
    return StringIdentifier.fromProperties(table.properties());
  }
}

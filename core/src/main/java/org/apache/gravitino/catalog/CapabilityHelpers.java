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

import static org.apache.gravitino.rel.Column.DEFAULT_VALUE_NOT_SET;
import static org.apache.gravitino.rel.Column.INITIAL_DEFAULT_VALUE_NOT_SET;
import static org.apache.gravitino.rel.expressions.transforms.Transforms.NAME_OF_IDENTITY;
import static org.apache.gravitino.utils.NameIdentifierUtil.getCatalogIdentifier;

import com.google.common.base.Preconditions;
import com.google.common.collect.ObjectArrays;
import java.io.IOException;
import java.util.Arrays;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.SupportsSystemTable;
import org.apache.gravitino.connector.SupportsTableNameResolution;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.capability.CapabilityResult;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.NotInUseException;
import org.apache.gravitino.file.FilesetChange;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.model.ModelChange;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.ViewChange;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.FunctionExpression;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.sorts.SortOrders;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.partitions.IdentityPartition;
import org.apache.gravitino.rel.partitions.ListPartition;
import org.apache.gravitino.rel.partitions.Partition;
import org.apache.gravitino.rel.partitions.Partitions;
import org.apache.gravitino.rel.partitions.RangePartition;

public class CapabilityHelpers {

  /**
   * Maps a normalized table identifier to the identifier under which the table is physically stored
   * by the catalog's backend, when the catalog implements the connector-side {@link
   * SupportsTableNameResolution} capability; otherwise returns {@code normalizedIdent} unchanged.
   *
   * <p>This is the single resolution path shared by the authorization layer (so a request is
   * authorized against the physical name) and the table dispatcher (so the operation runs on the
   * same physical name), which keeps the authorized identifier and the operated-on identifier
   * identical.
   *
   * <p>For the vast majority of catalogs — those that do not implement the capability — this is a
   * pure identity call: no differently-cased object is consulted, no extra source access is made
   * beyond the single {@code doWithCatalog} used to reach the catalog's operations. Resolution is
   * best-effort and takes no lock; a concurrent rename/recreate surfaces as the normal {@code
   * NoSuchTableException} from the subsequent locked operation.
   *
   * @param normalizedIdent the case-normalized table identifier
   * @param catalogManager the catalog manager used to reach the catalog operations
   * @return the identifier under which the table is physically stored, or {@code normalizedIdent}
   *     unchanged when the catalog does not opt in or no unambiguous mapping applies
   */
  public static NameIdentifier resolvePhysicalTableName(
      NameIdentifier normalizedIdent, CatalogManager catalogManager) {
    NameIdentifier catalogIdent = getCatalogIdentifier(normalizedIdent);
    try {
      return catalogManager.doWithCatalog(
          catalogIdent,
          catalog -> {
            CatalogOperations catalogOps = catalog.ops();
            if (catalogOps instanceof SupportsTableNameResolution) {
              return ((SupportsTableNameResolution) catalogOps).resolveTableName(normalizedIdent);
            }
            return normalizedIdent;
          });
    } catch (NoSuchCatalogException e) {
      throw e;
    } catch (RuntimeException e) {
      throw new RuntimeException(
          "Failed to resolve physical table name for: " + normalizedIdent, e);
    }
  }

  /**
   * Resolves a system (or branch) table identifier to its owning base table identifier when the
   * identifier can refer to a derived system table and the catalog implements {@link
   * SupportsSystemTable}; otherwise returns {@link Optional#empty()} without touching the catalog.
   *
   * @param tableIdent the requested table identifier ({@code metalake.catalog.schema.table})
   * @param catalogManager the catalog manager used to reach the catalog operations
   * @return the owning base table identifier, or {@link Optional#empty()} if the table is an
   *     ordinary table or the catalog does not expose system tables
   */
  public static Optional<NameIdentifier> resolveSystemTableBase(
      NameIdentifier tableIdent, CatalogManager catalogManager) {
    if (!SupportsSystemTable.mayBeSystemTable(tableIdent) || catalogManager == null) {
      return Optional.empty();
    }
    NameIdentifier catalogIdent = getCatalogIdentifier(tableIdent);
    try {
      return Optional.ofNullable(
              catalogManager.doWithCatalog(
                  catalogIdent,
                  catalog -> {
                    CatalogOperations catalogOps = catalog.ops();
                    if (catalogOps instanceof SupportsSystemTable) {
                      return ((SupportsSystemTable) catalogOps).resolveBaseTable(tableIdent);
                    }
                    return Optional.<NameIdentifier>empty();
                  }))
          .orElse(Optional.empty());
    } catch (NotFoundException | NotInUseException e) {
      return Optional.empty();
    }
  }

  /**
   * Runs {@code fn} with the {@link Capability} of the catalog that owns {@code ident}, while a
   * catalog lease is held and the catalog ClassLoader is the thread context ClassLoader.
   *
   * <p>A capability is loaded by the catalog ClassLoader, and its methods can load more classes
   * from it on first use. The lease keeps that ClassLoader open until {@code fn} returns, even if
   * the catalog is evicted from the cache meanwhile. A retired catalog is reloaded by the lease, so
   * {@code fn} runs at most once.
   *
   * <p>{@code fn} must only compute values from the capability, such as normalized names or
   * changes, and must not return or keep the capability. It must not call the backend or the entity
   * store: those calls belong after this method returns, outside the catalog ClassLoader.
   *
   * @param ident any identifier inside the catalog
   * @param catalogManager the catalog manager that loads the catalog
   * @param fn the computation on the capability
   * @param <R> the result type
   * @return the result of {@code fn}
   * @throws NoSuchCatalogException if the catalog does not exist
   * @throws RuntimeException the exception thrown by {@code fn}, unchanged, or a wrapper of a
   *     failure to load the catalog or its capability
   */
  public static <R> R withCapability(
      NameIdentifier ident, CatalogManager catalogManager, Function<Capability, R> fn) {
    NameIdentifier catalogIdent = getCatalogIdentifier(ident);
    try {
      return catalogManager.doWithCatalog(
          catalogIdent,
          catalog -> {
            Capability capability = catalog.capability();
            try {
              return fn.apply(capability);
            } catch (RuntimeException e) {
              // Keep the caller's exception, such as an invalid name, apart from load failures.
              throw new CapabilityCallbackException(e);
            }
          });
    } catch (CapabilityCallbackException e) {
      throw e.callbackFailure();
    } catch (NoSuchCatalogException e) {
      throw e;
    } catch (RuntimeException e) {
      throw new RuntimeException("Failed to get capabilities for catalog: " + catalogIdent, e);
    }
  }

  /**
   * Normalizes the identifier of an existing catalog object to the identifier stored by Gravitino.
   * Tag and authorization lookups use it, so they find the same stored object.
   *
   * <ul>
   *   <li>Names follow the catalog's case rules for each scope.
   *   <li>A table, or the parent table of a column, is resolved to its physical name by {@link
   *       #resolvePhysicalTableName}.
   *   <li>A column keeps the requested name when its table has a stored column with exactly that
   *       name. A custom {@link Capability#normalizeName} can fold a name that the source stored
   *       with another case, and an exact name must still find that column.
   *   <li>A Semantic Model name is owned by Gravitino, so only its schema is normalized.
   * </ul>
   *
   * @param ident the entity identifier of the object
   * @param scope the capability scope of the object
   * @param catalogManager the catalog manager used to load capabilities and resolve table names
   * @param entityStore supplies the entity store that holds the stored columns of a table. It is
   *     called only for a column whose name the catalog rules change.
   * @return the normalized identifier
   * @throws NoSuchCatalogException if the catalog does not exist
   * @throws RuntimeException if capabilities, the physical table name or the stored table cannot be
   *     loaded
   */
  public static NameIdentifier normalizeMetadataIdentifier(
      NameIdentifier ident,
      Capability.Scope scope,
      CatalogManager catalogManager,
      Supplier<EntityStore> entityStore) {
    if (scope == Capability.Scope.COLUMN) {
      NameIdentifier tableIdent = NameIdentifier.of(ident.namespace().levels());
      // Only the name rules run with the capability; table resolution and the entity store run
      // after the capability call returns.
      Pair<NameIdentifier, String> normalized =
          withCapability(
              ident,
              catalogManager,
              capability ->
                  Pair.of(
                      applyCaseSensitive(tableIdent, Capability.Scope.TABLE, capability),
                      applyCaseSensitiveOnName(scope, ident.name(), capability)));
      NameIdentifier table = resolvePhysicalTableName(normalized.getLeft(), catalogManager);
      String column = normalized.getRight();
      if (!column.equals(ident.name()) && hasStoredColumn(table, ident.name(), entityStore.get())) {
        column = ident.name();
      }
      return NameIdentifier.of(
          Namespace.of(ObjectArrays.concat(table.namespace().levels(), table.name())), column);
    }

    if (scope == Capability.Scope.SEMANTIC_MODEL) {
      return NameIdentifier.of(
          withCapability(
              ident,
              catalogManager,
              capability -> applyCaseSensitive(ident.namespace(), scope, capability)),
          ident.name());
    }

    NameIdentifier normalized =
        withCapability(
            ident, catalogManager, capability -> applyCaseSensitive(ident, scope, capability));
    return scope == Capability.Scope.TABLE
        ? resolvePhysicalTableName(normalized, catalogManager)
        : normalized;
  }

  public static Column[] applyCapabilities(Column[] columns, Capability capabilities) {
    return Arrays.stream(columns)
        .map(c -> applyCapabilities(c, capabilities))
        .toArray(Column[]::new);
  }

  public static TableChange[] applyCapabilities(Capability capabilities, TableChange... changes) {
    return Arrays.stream(changes)
        .map(
            change -> {
              if (change instanceof TableChange.ColumnChange) {
                return applyCapabilities((TableChange.ColumnChange) change, capabilities);

              } else if (change instanceof TableChange.RenameTable) {
                return applyCapabilities((TableChange.RenameTable) change, capabilities);
              }
              return change;
            })
        .toArray(TableChange[]::new);
  }

  public static FilesetChange[] applyCapabilities(
      Capability capabilities, FilesetChange... changes) {
    return Arrays.stream(changes)
        .map(
            change -> {
              if (change instanceof FilesetChange.RenameFileset) {
                return applyCapabilities((FilesetChange.RenameFileset) change, capabilities);
              }
              return change;
            })
        .toArray(FilesetChange[]::new);
  }

  public static ModelChange[] applyCapabilities(Capability capabilities, ModelChange... changes) {
    return Arrays.stream(changes)
        .map(
            change -> {
              if (change instanceof ModelChange.RenameModel) {
                return applyCapabilities((ModelChange.RenameModel) change, capabilities);
              }
              return change;
            })
        .toArray(ModelChange[]::new);
  }

  public static ViewChange[] applyCapabilities(Capability capabilities, ViewChange... changes) {
    return Arrays.stream(changes)
        .map(
            change -> {
              if (change instanceof ViewChange.RenameView) {
                return applyCapabilities((ViewChange.RenameView) change, capabilities);
              }
              return change;
            })
        .toArray(ViewChange[]::new);
  }

  public static NameIdentifier[] applyCapabilities(
      NameIdentifier[] idents, Capability.Scope scope, Capability capabilities) {
    return Arrays.stream(idents)
        .map(ident -> applyCapabilities(ident, scope, capabilities))
        .toArray(NameIdentifier[]::new);
  }

  public static NameIdentifier applyCapabilities(
      NameIdentifier ident, Capability.Scope scope, Capability capabilities) {
    Namespace namespace = ident.namespace();
    namespace = applyCapabilities(namespace, scope, capabilities);

    String name = applyCapabilitiesOnName(scope, ident.name(), capabilities);
    return NameIdentifier.of(namespace, name);
  }

  public static NameIdentifier[] applyCaseSensitive(
      NameIdentifier[] idents, Capability.Scope scope, Capability capabilities) {
    return Arrays.stream(idents)
        .map(ident -> applyCaseSensitive(ident, scope, capabilities))
        .toArray(NameIdentifier[]::new);
  }

  public static NameIdentifier applyCaseSensitive(
      NameIdentifier ident, Capability.Scope scope, Capability capabilities) {
    Namespace namespace = applyCaseSensitive(ident.namespace(), scope, capabilities);

    String name = applyCaseSensitiveOnName(scope, ident.name(), capabilities);
    return NameIdentifier.of(namespace, name);
  }

  /**
   * Loads the catalog capability for {@code ident} and applies its case-sensitivity rules.
   *
   * @param ident the identifier to normalize
   * @param scope the identifier's capability scope
   * @param catalogManager the catalog manager used to load the capability
   * @return the case-normalized identifier
   */
  public static NameIdentifier applyCaseSensitive(
      NameIdentifier ident, Capability.Scope scope, CatalogManager catalogManager) {
    return withCapability(
        ident, catalogManager, capability -> applyCaseSensitive(ident, scope, capability));
  }

  public static Namespace applyCaseSensitive(
      Namespace namespace, Capability.Scope identScope, Capability capabilities) {
    String metalake = namespace.level(0);
    String catalog = namespace.level(1);
    if (hasSchemaParent(identScope)) {
      String schema = namespace.level(namespace.length() - 1);
      schema = applyCaseSensitiveOnName(Capability.Scope.SCHEMA, schema, capabilities);
      return Namespace.of(metalake, catalog, schema);
    }
    return namespace;
  }

  public static Partition[] applyCaseSensitive(Partition[] partitions, Capability capabilities) {
    return Arrays.stream(partitions)
        .map(p -> applyCaseSensitive(p, capabilities))
        .toArray(Partition[]::new);
  }

  public static Partition applyCaseSensitive(Partition partition, Capability capabilities) {
    String newName =
        applyCaseSensitiveOnName(Capability.Scope.PARTITION, partition.name(), capabilities);
    if (partition instanceof IdentityPartition) {
      IdentityPartition identityPartition = (IdentityPartition) partition;
      return Partitions.identity(
          newName,
          identityPartition.fieldNames(),
          identityPartition.values(),
          identityPartition.properties());

    } else if (partition instanceof ListPartition) {
      ListPartition listPartition = (ListPartition) partition;
      return Partitions.list(newName, listPartition.lists(), listPartition.properties());

    } else if (partition instanceof RangePartition) {
      RangePartition rangePartition = (RangePartition) partition;
      return Partitions.range(
          newName, rangePartition.upper(), rangePartition.lower(), rangePartition.properties());

    } else {
      throw new IllegalArgumentException("Unknown partition type: " + partition.getClass());
    }
  }

  public static Transform[] applyCapabilities(Transform[] transforms, Capability capabilities) {
    return Arrays.stream(transforms)
        .map(t -> applyCapabilities(t, capabilities))
        .toArray(Transform[]::new);
  }

  public static Distribution applyCapabilities(Distribution distribution, Capability capabilities) {
    Expression[] expressions = applyCapabilities(distribution.expressions(), capabilities);
    return Distributions.of(distribution.strategy(), distribution.number(), expressions);
  }

  public static SortOrder[] applyCapabilities(SortOrder[] sortOrders, Capability capabilities) {
    return Arrays.stream(sortOrders)
        .map(s -> applyCapabilities(s, capabilities))
        .toArray(SortOrder[]::new);
  }

  public static Index[] applyCapabilities(Index[] indexes, Capability capabilities) {
    return Arrays.stream(indexes)
        .map(i -> applyCapabilities(i, capabilities))
        .toArray(Index[]::new);
  }

  public static Namespace applyCapabilities(
      Namespace namespace, Capability.Scope identScope, Capability capabilities) {
    String metalake = namespace.level(0);
    String catalog = namespace.level(1);
    if (hasSchemaParent(identScope)) {
      String schema = namespace.level(namespace.length() - 1);
      schema = applyCapabilitiesOnName(Capability.Scope.SCHEMA, schema, capabilities);
      return Namespace.of(metalake, catalog, schema);
    }
    return namespace;
  }

  private static boolean hasStoredColumn(
      NameIdentifier table, String column, EntityStore entityStore) {
    try {
      return entityStore.get(table, Entity.EntityType.TABLE, TableEntity.class).columns().stream()
          .anyMatch(storedColumn -> storedColumn.name().equals(column));
    } catch (NoSuchEntityException e) {
      return false;
    } catch (IOException e) {
      throw new RuntimeException("Failed to load stored columns of table: " + table, e);
    }
  }

  private static boolean hasSchemaParent(Capability.Scope resourceScope) {
    switch (resourceScope) {
      case TABLE:
      case VIEW:
      case FILESET:
      case TOPIC:
      case MODEL:
      case FUNCTION:
      case SEMANTIC_MODEL:
        return true;
      default:
        return false;
    }
  }

  private static Index applyCapabilities(Index index, Capability capabilities) {
    return Indexes.of(
        index.type(),
        index.name(),
        applyCapabilities(index.fieldNames(), capabilities),
        index.properties());
  }

  private static String[][] applyCapabilities(String[][] fieldNames, Capability capabilities) {
    String[][] standardizeFieldNames = new String[fieldNames.length][];
    for (int i = 0; i < standardizeFieldNames.length; i++) {
      standardizeFieldNames[i] = applyCapabilities(fieldNames[i], capabilities);
    }
    return standardizeFieldNames;
  }

  private static String[] applyCapabilities(String[] fieldName, Capability capabilities) {
    applyNameSpecification(Capability.Scope.COLUMN, fieldName[0], capabilities);
    return applyCaseSensitiveOnColumnName(fieldName, capabilities);
  }

  private static Transform applyCapabilities(Transform transform, Capability capabilities) {
    if (transform instanceof Transform.SingleFieldTransform) {
      String[] standardizeFieldName =
          applyCapabilities(((Transform.SingleFieldTransform) transform).fieldName(), capabilities);
      switch (transform.name()) {
        case NAME_OF_IDENTITY:
          return Transforms.identity(standardizeFieldName);
        case Transforms.NAME_OF_YEAR:
          return Transforms.year(standardizeFieldName);
        case Transforms.NAME_OF_MONTH:
          return Transforms.month(standardizeFieldName);
        case Transforms.NAME_OF_DAY:
          return Transforms.day(standardizeFieldName);
        case Transforms.NAME_OF_HOUR:
          return Transforms.hour(standardizeFieldName);
        default:
          throw new IllegalArgumentException("Unsupported transform: " + transform.name());
      }

    } else if (transform instanceof Transforms.BucketTransform) {
      Transforms.BucketTransform bucketTransform = (Transforms.BucketTransform) transform;
      return Transforms.bucket(
          bucketTransform.numBuckets(),
          applyCapabilities(bucketTransform.fieldNames(), capabilities));

    } else if (transform instanceof Transforms.TruncateTransform) {
      Transforms.TruncateTransform truncateTransform = (Transforms.TruncateTransform) transform;
      return Transforms.truncate(
          truncateTransform.width(),
          applyCapabilities(truncateTransform.fieldName(), capabilities));

    } else if (transform instanceof Transforms.ListTransform) {
      Transforms.ListTransform listTransform = (Transforms.ListTransform) transform;
      ListPartition[] assignments =
          Arrays.stream(listTransform.assignments())
              .map(l -> applyCaseSensitive(l, capabilities))
              .toArray(ListPartition[]::new);
      return Transforms.list(
          applyCapabilities(listTransform.fieldNames(), capabilities), assignments);

    } else if (transform instanceof Transforms.RangeTransform) {
      Transforms.RangeTransform rangeTransform = (Transforms.RangeTransform) transform;
      RangePartition[] assignments =
          Arrays.stream(rangeTransform.assignments())
              .map(r -> applyCaseSensitive(r, capabilities))
              .toArray(RangePartition[]::new);
      return Transforms.range(
          applyCapabilities(rangeTransform.fieldName(), capabilities), assignments);

    } else if (transform instanceof Transforms.ApplyTransform) {
      return Transforms.apply(
          transform.name(), applyCapabilities(transform.arguments(), capabilities));

    } else {
      throw new IllegalArgumentException("Unsupported transform: " + transform.name());
    }
  }

  private static SortOrder applyCapabilities(SortOrder sortOrder, Capability capabilities) {
    Expression expression = applyCapabilities(sortOrder.expression(), capabilities);
    return SortOrders.of(expression, sortOrder.direction(), sortOrder.nullOrdering());
  }

  private static Expression[] applyCapabilities(Expression[] expressions, Capability capabilities) {
    return Arrays.stream(expressions)
        .map(e -> applyCapabilities(e, capabilities))
        .toArray(Expression[]::new);
  }

  private static Expression applyCapabilities(Expression expression, Capability capabilities) {
    if (expression instanceof NamedReference.FieldReference) {
      NamedReference.FieldReference ref = (NamedReference.FieldReference) expression;
      String[] fieldName = applyCapabilities(ref.fieldName(), capabilities);
      return NamedReference.field(fieldName);

    } else if (expression instanceof FunctionExpression) {
      FunctionExpression functionExpression = (FunctionExpression) expression;
      return FunctionExpression.of(
          functionExpression.functionName(),
          applyCapabilities(functionExpression.arguments(), capabilities));
    }
    return expression;
  }

  private static FilesetChange applyCapabilities(
      FilesetChange.RenameFileset renameFileset, Capability capabilities) {
    applyNameSpecification(Capability.Scope.FILESET, renameFileset.getNewName(), capabilities);
    String newName =
        applyCaseSensitiveOnName(
            Capability.Scope.FILESET, renameFileset.getNewName(), capabilities);
    return FilesetChange.rename(newName);
  }

  private static ModelChange applyCapabilities(
      ModelChange.RenameModel renameModel, Capability capabilities) {
    applyNameSpecification(Capability.Scope.MODEL, renameModel.newName(), capabilities);
    String newName =
        applyCaseSensitiveOnName(Capability.Scope.MODEL, renameModel.newName(), capabilities);
    return ModelChange.rename(newName);
  }

  private static ViewChange applyCapabilities(
      ViewChange.RenameView renameView, Capability capabilities) {
    applyNameSpecification(Capability.Scope.VIEW, renameView.getNewName(), capabilities);
    String newName =
        applyCaseSensitiveOnName(Capability.Scope.VIEW, renameView.getNewName(), capabilities);
    return ViewChange.rename(newName);
  }

  private static TableChange applyCapabilities(
      TableChange.RenameTable renameTable, Capability capabilities) {
    applyNameSpecification(Capability.Scope.TABLE, renameTable.getNewName(), capabilities);
    String newName =
        applyCaseSensitiveOnName(Capability.Scope.TABLE, renameTable.getNewName(), capabilities);
    String newSchemaName =
        renameTable
            .getNewSchemaName()
            .map(
                s -> {
                  applyNameSpecification(Capability.Scope.SCHEMA, s, capabilities);
                  return applyCaseSensitiveOnName(Capability.Scope.SCHEMA, s, capabilities);
                })
            .orElse(null);
    return TableChange.rename(newName, newSchemaName);
  }

  private static void applyExistingColumnName(String name, Capability capabilities) {
    CapabilityResult result =
        capabilities.specificationOnExistingName(Capability.Scope.COLUMN, name);
    Preconditions.checkArgument(
        result.supported(), result.unsupportedMessage() + " Illegal name: " + name);
  }

  private static TableChange applyCapabilities(
      TableChange.ColumnChange change, Capability capabilities) {
    if (change instanceof TableChange.AddColumn) {
      return applyCapabilities((TableChange.AddColumn) change, capabilities);
    }

    applyExistingColumnName(change.fieldName()[0], capabilities);
    String[] fieldName = applyCaseSensitiveOnColumnName(change.fieldName(), capabilities);

    if (change instanceof TableChange.UpdateColumnNullability) {
      return applyCapabilities((TableChange.UpdateColumnNullability) change, capabilities);

    } else if (change instanceof TableChange.UpdateColumnDefaultValue) {
      return applyCapabilities(((TableChange.UpdateColumnDefaultValue) change), capabilities);

    } else if (change instanceof TableChange.RenameColumn) {
      return applyCapabilities((TableChange.RenameColumn) change, capabilities);

    } else if (change instanceof TableChange.DeleteColumn) {
      return TableChange.deleteColumn(fieldName, ((TableChange.DeleteColumn) change).getIfExists());

    } else if (change instanceof TableChange.UpdateColumnAutoIncrement) {
      return TableChange.updateColumnAutoIncrement(
          fieldName, ((TableChange.UpdateColumnAutoIncrement) change).isAutoIncrement());

    } else if (change instanceof TableChange.UpdateColumnComment) {
      return TableChange.updateColumnComment(
          fieldName, ((TableChange.UpdateColumnComment) change).getNewComment());

    } else if (change instanceof TableChange.UpdateColumnPosition) {
      TableChange.UpdateColumnPosition updateColumnPosition =
          (TableChange.UpdateColumnPosition) change;
      return TableChange.updateColumnPosition(
          fieldName,
          normalizeColumnPosition(
              updateColumnPosition.getPosition(), capabilities, fieldName.length == 1));

    } else if (change instanceof TableChange.UpdateColumnType) {
      return TableChange.updateColumnType(
          fieldName, ((TableChange.UpdateColumnType) change).getNewDataType());

    } else {
      throw new IllegalArgumentException("Unsupported column change: " + change);
    }
  }

  private static TableChange applyCapabilities(
      TableChange.AddColumn addColumn, Capability capabilities) {
    Column column =
        Column.of(
            addColumn.fieldName()[0],
            addColumn.getDataType(),
            addColumn.getComment(),
            addColumn.isNullable(),
            addColumn.isAutoIncrement(),
            addColumn.getDefaultValue());
    applyColumnNotNull(column, capabilities);
    applyColumnDefaultValue(column, capabilities);

    boolean topLevel = addColumn.fieldName().length == 1;
    if (topLevel) {
      applyNameSpecification(Capability.Scope.COLUMN, column.name(), capabilities);
    } else {
      // For a nested addition the first component names an existing parent column.
      applyExistingColumnName(addColumn.fieldName()[0], capabilities);
    }
    return TableChange.addColumn(
        applyCaseSensitiveOnColumnName(addColumn.fieldName(), capabilities),
        column.dataType(),
        column.comment(),
        normalizeColumnPosition(addColumn.getPosition(), capabilities, topLevel),
        column.nullable(),
        column.autoIncrement(),
        column.defaultValue());
  }

  private static TableChange.ColumnPosition normalizeColumnPosition(
      TableChange.ColumnPosition position, Capability capabilities, boolean topLevel) {
    // Nested siblings follow the connector's own field rules rather than top-level name rules.
    if (position instanceof TableChange.After && topLevel) {
      // AFTER identifies an existing sibling; it does not introduce a new column name.
      String afterColumn = ((TableChange.After) position).getColumn();
      applyExistingColumnName(afterColumn, capabilities);
      return TableChange.ColumnPosition.after(
          applyCaseSensitiveOnName(Capability.Scope.COLUMN, afterColumn, capabilities));
    }
    return position;
  }

  private static TableChange applyCapabilities(
      TableChange.UpdateColumnNullability updateColumnNullability, Capability capabilities) {

    applyColumnNotNull(
        String.join(".", updateColumnNullability.fieldName()),
        updateColumnNullability.nullable(),
        capabilities);

    return TableChange.updateColumnNullability(
        applyCaseSensitiveOnColumnName(updateColumnNullability.fieldName(), capabilities),
        updateColumnNullability.nullable());
  }

  private static TableChange applyCapabilities(
      TableChange.UpdateColumnDefaultValue updateColumnDefaultValue, Capability capabilities) {
    applyColumnDefaultValue(
        String.join(".", updateColumnDefaultValue.fieldName()),
        updateColumnDefaultValue.getNewDefaultValue(),
        capabilities);

    return TableChange.updateColumnDefaultValue(
        applyCaseSensitiveOnColumnName(updateColumnDefaultValue.fieldName(), capabilities),
        updateColumnDefaultValue.getNewDefaultValue());
  }

  private static TableChange applyCapabilities(
      TableChange.RenameColumn renameColumn, Capability capabilities) {
    String[] fieldName = applyCaseSensitiveOnColumnName(renameColumn.fieldName(), capabilities);
    String newName = renameColumn.getNewName();
    if (fieldName.length == 1) {
      newName = applyCapabilitiesOnName(Capability.Scope.COLUMN, newName, capabilities);
    }
    return TableChange.renameColumn(fieldName, newName);
  }

  private static Column applyCapabilities(Column column, Capability capabilities) {
    Preconditions.checkArgument(
        !column.generated(),
        "Column %s is generated by the source. Generated column metadata is read-only.",
        column.name());
    applyColumnNotNull(column, capabilities);
    applyColumnDefaultValue(column, capabilities);

    return Column.of(
        applyCapabilitiesOnName(Capability.Scope.COLUMN, column.name(), capabilities),
        column.dataType(),
        column.comment(),
        column.nullable(),
        column.autoIncrement(),
        column.defaultValue(),
        column.initialDefaultValue());
  }

  static String applyCapabilitiesOnName(
      Capability.Scope scope, String name, Capability capabilities) {
    applyNameSpecification(scope, name, capabilities);
    return applyCaseSensitiveOnName(scope, name, capabilities);
  }

  public static String applyCaseSensitiveOnName(
      Capability.Scope scope, String name, Capability capabilities) {
    if (name == null) {
      return null;
    }
    String normalizedName = capabilities.normalizeName(scope, name);
    if (normalizedName == null) {
      throw new IllegalArgumentException(
          String.format(
              "Capability.normalizeName(%s, %s) must not return null for a non-null name",
              scope, name));
    }
    return normalizedName;
  }

  private static String[] applyCaseSensitiveOnColumnName(String[] name, Capability capabilities) {
    String normalizedFirstName =
        applyCaseSensitiveOnName(Capability.Scope.COLUMN, name[0], capabilities);
    if (normalizedFirstName.equals(name[0])) {
      return name;
    }
    String[] standardizeColumnName = Arrays.copyOf(name, name.length);
    standardizeColumnName[0] = normalizedFirstName;
    return standardizeColumnName;
  }

  private static void applyColumnNotNull(Column column, Capability capabilities) {
    applyColumnNotNull(column.name(), column.nullable(), capabilities);
  }

  private static void applyColumnNotNull(
      String columnName, boolean nullable, Capability capabilities) {
    Preconditions.checkArgument(
        capabilities.columnNotNull().supported() || nullable,
        capabilities.columnNotNull().unsupportedMessage() + " Illegal column: " + columnName);
  }

  private static void applyColumnDefaultValue(Column column, Capability capabilities) {
    applyColumnDefaultValue(column.name(), column.defaultValue(), capabilities);
    applyColumnInitialDefaultValue(column.name(), column.initialDefaultValue());
  }

  private static void applyColumnDefaultValue(
      String columnName, Expression defaultValue, Capability capabilities) {
    Preconditions.checkArgument(
        capabilities.columnDefaultValue().supported() || DEFAULT_VALUE_NOT_SET.equals(defaultValue),
        capabilities.columnDefaultValue().unsupportedMessage() + " Illegal column: " + columnName);
  }

  /**
   * Rejects setting {@code initialDefaultValue} on create/add-column. Catalogs that support write
   * defaults (e.g. MySQL) still do not apply Iceberg-style initial defaults, so reusing {@link
   * Capability#columnDefaultValue()} would accept a value the catalog silently drops. Until a
   * catalog can write initial defaults, require unset ({@code null} or {@link
   * Column#INITIAL_DEFAULT_VALUE_NOT_SET}).
   */
  private static void applyColumnInitialDefaultValue(
      String columnName, Expression initialDefaultValue) {
    Preconditions.checkArgument(
        initialDefaultValue == null || INITIAL_DEFAULT_VALUE_NOT_SET.equals(initialDefaultValue),
        "Column initial default value is read-only for now: catalogs may return it on load "
            + "(e.g. Iceberg v3), but setting it on create/add-column is not supported by any "
            + "catalog capability yet. Illegal column: "
            + columnName);
  }

  private static void applyNameSpecification(
      Capability.Scope scope, String name, Capability capabilities) {
    Preconditions.checkArgument(
        capabilities.specificationOnName(scope, name).supported(),
        capabilities.specificationOnName(scope, name).unsupportedMessage()
            + " Illegal name: "
            + name);
  }

  /** Carries an exception thrown by a {@link #withCapability} callback through the catalog call. */
  private static final class CapabilityCallbackException extends RuntimeException {
    private CapabilityCallbackException(RuntimeException cause) {
      super(cause);
    }

    private RuntimeException callbackFailure() {
      return (RuntimeException) getCause();
    }
  }
}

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

package org.apache.gravitino.listener;

import java.util.Map;
import java.util.function.Supplier;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.TableOperationDispatcher;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.listener.api.event.AlterTableEvent;
import org.apache.gravitino.listener.api.event.AlterTableFailureEvent;
import org.apache.gravitino.listener.api.event.AlterTablePreEvent;
import org.apache.gravitino.listener.api.event.CreateTableEvent;
import org.apache.gravitino.listener.api.event.CreateTableFailureEvent;
import org.apache.gravitino.listener.api.event.CreateTablePreEvent;
import org.apache.gravitino.listener.api.event.DropTableEvent;
import org.apache.gravitino.listener.api.event.DropTableFailureEvent;
import org.apache.gravitino.listener.api.event.DropTablePreEvent;
import org.apache.gravitino.listener.api.event.ListTableEvent;
import org.apache.gravitino.listener.api.event.ListTableFailureEvent;
import org.apache.gravitino.listener.api.event.ListTablePreEvent;
import org.apache.gravitino.listener.api.event.LoadTableEvent;
import org.apache.gravitino.listener.api.event.LoadTableFailureEvent;
import org.apache.gravitino.listener.api.event.LoadTablePreEvent;
import org.apache.gravitino.listener.api.event.PurgeTableEvent;
import org.apache.gravitino.listener.api.event.PurgeTableFailureEvent;
import org.apache.gravitino.listener.api.event.PurgeTablePreEvent;
import org.apache.gravitino.listener.api.info.TableInfo;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.gravitino.utils.RequestContext;

/**
 * {@code TableEventDispatcher} is a decorator for {@link TableDispatcher} that not only delegates
 * table operations to the underlying catalog dispatcher but also dispatches corresponding events to
 * an {@link org.apache.gravitino.listener.EventBus} after each operation is completed. This allows
 * for event-driven workflows or monitoring of table operations.
 *
 * <p>Create, alter, and load attach optional extras stashed on {@link RequestContext} so an inner
 * dispatcher can contribute {@code customInfo} to the terminal event without publishing a sibling
 * event that consumers would have to correlate.
 */
public class TableEventDispatcher implements TableDispatcher {

  private final EventBus eventBus;
  private final TableDispatcher dispatcher;

  /**
   * Constructs a TableEventDispatcher with a specified EventBus and TableCatalog.
   *
   * @param eventBus The EventBus to which events will be dispatched.
   * @param dispatcher The underlying {@link TableOperationDispatcher} that will perform the actual
   *     table operations.
   */
  public TableEventDispatcher(EventBus eventBus, TableDispatcher dispatcher) {
    this.eventBus = eventBus;
    this.dispatcher = dispatcher;
  }

  /** {@inheritDoc} */
  @Override
  public Table importTable(NameIdentifier ident, AuditInfo auditInfo) throws NoSuchTableException {
    return dispatcher.importTable(ident, auditInfo);
  }

  @Override
  public NameIdentifier[] listTables(Namespace namespace) throws NoSuchSchemaException {
    eventBus.dispatchEvent(new ListTablePreEvent(PrincipalUtils.getCurrentUserName(), namespace));
    try {
      NameIdentifier[] nameIdentifiers = dispatcher.listTables(namespace);
      eventBus.dispatchEvent(
          new ListTableEvent(
              PrincipalUtils.getCurrentUserName(),
              namespace,
              nameIdentifiers != null ? nameIdentifiers.length : -1));
      return nameIdentifiers;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new ListTableFailureEvent(PrincipalUtils.getCurrentUserName(), namespace, e));
      throw e;
    }
  }

  @Override
  public Table loadTable(NameIdentifier ident) throws NoSuchTableException {
    return loadTableWithEvents(ident, () -> dispatcher.loadTable(ident));
  }

  /** {@inheritDoc} */
  @Override
  public Table loadStoredTable(NameIdentifier ident) throws NoSuchTableException {
    return loadTableWithEvents(ident, () -> dispatcher.loadStoredTable(ident));
  }

  @Override
  public Table createTable(
      NameIdentifier ident,
      Column[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitions,
      Distribution distribution,
      SortOrder[] sortOrders,
      Index[] indexes)
      throws NoSuchSchemaException, TableAlreadyExistsException {
    TableInfo createTableRequest =
        new TableInfo(
            ident.name(),
            columns,
            comment,
            properties,
            partitions,
            distribution,
            sortOrders,
            indexes,
            null);
    eventBus.dispatchEvent(
        new CreateTablePreEvent(PrincipalUtils.getCurrentUserName(), ident, createTableRequest));
    try {
      Table table =
          dispatcher.createTable(
              ident, columns, comment, properties, partitions, distribution, sortOrders, indexes);
      Map<String, String> extras = RequestContext.takeAuditExtras();
      eventBus.dispatchEvent(
          extras.isEmpty()
              ? new CreateTableEvent(
                  PrincipalUtils.getCurrentUserName(), ident, new TableInfo(table))
              : new CreateTableEvent(
                  PrincipalUtils.getCurrentUserName(), ident, new TableInfo(table), extras));
      return table;
    } catch (Exception e) {
      Map<String, String> extras = RequestContext.takeAuditExtras();
      eventBus.dispatchEvent(
          extras.isEmpty()
              ? new CreateTableFailureEvent(
                  PrincipalUtils.getCurrentUserName(), ident, e, createTableRequest)
              : new CreateTableFailureEvent(
                  PrincipalUtils.getCurrentUserName(), ident, e, createTableRequest, extras));
      throw e;
    }
  }

  @Override
  public Table alterTable(NameIdentifier ident, TableChange... changes)
      throws NoSuchTableException, IllegalArgumentException {
    eventBus.dispatchEvent(
        new AlterTablePreEvent(PrincipalUtils.getCurrentUserName(), ident, changes));
    try {
      Table table = dispatcher.alterTable(ident, changes);
      Map<String, String> extras = RequestContext.takeAuditExtras();
      eventBus.dispatchEvent(
          extras.isEmpty()
              ? new AlterTableEvent(
                  PrincipalUtils.getCurrentUserName(), ident, changes, new TableInfo(table))
              : new AlterTableEvent(
                  PrincipalUtils.getCurrentUserName(),
                  ident,
                  changes,
                  new TableInfo(table),
                  extras));
      return table;
    } catch (Exception e) {
      Map<String, String> extras = RequestContext.takeAuditExtras();
      eventBus.dispatchEvent(
          extras.isEmpty()
              ? new AlterTableFailureEvent(PrincipalUtils.getCurrentUserName(), ident, e, changes)
              : new AlterTableFailureEvent(
                  PrincipalUtils.getCurrentUserName(), ident, e, changes, extras));
      throw e;
    }
  }

  @Override
  public boolean dropTable(NameIdentifier ident) {
    eventBus.dispatchEvent(new DropTablePreEvent(PrincipalUtils.getCurrentUserName(), ident));
    try {
      boolean isExists = dispatcher.dropTable(ident);
      eventBus.dispatchEvent(
          new DropTableEvent(PrincipalUtils.getCurrentUserName(), ident, isExists));
      return isExists;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new DropTableFailureEvent(PrincipalUtils.getCurrentUserName(), ident, e));
      throw e;
    }
  }

  @Override
  public boolean purgeTable(NameIdentifier ident) {
    eventBus.dispatchEvent(new PurgeTablePreEvent(PrincipalUtils.getCurrentUserName(), ident));
    try {
      boolean isExists = dispatcher.purgeTable(ident);
      eventBus.dispatchEvent(
          new PurgeTableEvent(PrincipalUtils.getCurrentUserName(), ident, isExists));
      return isExists;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new PurgeTableFailureEvent(PrincipalUtils.getCurrentUserName(), ident, e));
      throw e;
    }
  }

  @Override
  public boolean tableExists(NameIdentifier ident) {
    return dispatcher.tableExists(ident);
  }

  private Table loadTableWithEvents(NameIdentifier ident, Supplier<Table> load) {
    eventBus.dispatchEvent(new LoadTablePreEvent(PrincipalUtils.getCurrentUserName(), ident));
    try {
      Table table = load.get();
      Map<String, String> extras = RequestContext.takeAuditExtras();
      eventBus.dispatchEvent(
          extras.isEmpty()
              ? new LoadTableEvent(PrincipalUtils.getCurrentUserName(), ident, new TableInfo(table))
              : new LoadTableEvent(
                  PrincipalUtils.getCurrentUserName(), ident, new TableInfo(table), extras));
      return table;
    } catch (Exception e) {
      Map<String, String> extras = RequestContext.takeAuditExtras();
      eventBus.dispatchEvent(
          extras.isEmpty()
              ? new LoadTableFailureEvent(PrincipalUtils.getCurrentUserName(), ident, e)
              : new LoadTableFailureEvent(PrincipalUtils.getCurrentUserName(), ident, e, extras));
      throw e;
    }
  }
}

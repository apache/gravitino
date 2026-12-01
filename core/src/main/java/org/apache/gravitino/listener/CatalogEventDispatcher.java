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

import java.util.Collections;
import java.util.Map;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.CatalogChange;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.CatalogDispatcher;
import org.apache.gravitino.exceptions.CatalogAlreadyExistsException;
import org.apache.gravitino.exceptions.CatalogInUseException;
import org.apache.gravitino.exceptions.CatalogNotInUseException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NonEmptyEntityException;
import org.apache.gravitino.listener.api.event.AlterCatalogEvent;
import org.apache.gravitino.listener.api.event.AlterCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.AlterCatalogPreEvent;
import org.apache.gravitino.listener.api.event.CreateCatalogEvent;
import org.apache.gravitino.listener.api.event.CreateCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.CreateCatalogPreEvent;
import org.apache.gravitino.listener.api.event.DisableCatalogEvent;
import org.apache.gravitino.listener.api.event.DisableCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.DisableCatalogPreEvent;
import org.apache.gravitino.listener.api.event.DropCatalogEvent;
import org.apache.gravitino.listener.api.event.DropCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.DropCatalogPreEvent;
import org.apache.gravitino.listener.api.event.EnableCatalogEvent;
import org.apache.gravitino.listener.api.event.EnableCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.EnableCatalogPreEvent;
import org.apache.gravitino.listener.api.event.ListCatalogEvent;
import org.apache.gravitino.listener.api.event.ListCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.ListCatalogPreEvent;
import org.apache.gravitino.listener.api.event.LoadCatalogEvent;
import org.apache.gravitino.listener.api.event.LoadCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.LoadCatalogPreEvent;
import org.apache.gravitino.listener.api.event.TestConnectionEvent;
import org.apache.gravitino.listener.api.event.TestConnectionFailureEvent;
import org.apache.gravitino.listener.api.event.TestConnectionPreEvent;
import org.apache.gravitino.listener.api.info.CatalogInfo;
import org.apache.gravitino.secret.SecretBinding;
import org.apache.gravitino.secret.SecretReference;
import org.apache.gravitino.utils.PrincipalUtils;

/**
 * {@code CatalogEventDispatcher} is a decorator for {@link CatalogDispatcher} that not only
 * delegates catalog operations to the underlying catalog dispatcher but also dispatches
 * corresponding events to an {@link org.apache.gravitino.listener.EventBus} after each operation is
 * completed. This allows for event-driven workflows or monitoring of catalog operations.
 */
public class CatalogEventDispatcher implements CatalogDispatcher {
  private final EventBus eventBus;
  private final CatalogDispatcher dispatcher;

  /**
   * Constructs a CatalogEventDispatcher with a specified EventBus and CatalogDispatcher.
   *
   * @param eventBus The EventBus to which events will be dispatched.
   * @param dispatcher The underlying {@link CatalogDispatcher} that will perform the actual catalog
   *     operations.
   */
  public CatalogEventDispatcher(EventBus eventBus, CatalogDispatcher dispatcher) {
    this.eventBus = eventBus;
    this.dispatcher = dispatcher;
  }

  @Override
  public NameIdentifier[] listCatalogs(Namespace namespace) throws NoSuchMetalakeException {
    eventBus.dispatchEvent(new ListCatalogPreEvent(PrincipalUtils.getCurrentUserName(), namespace));
    try {
      NameIdentifier[] nameIdentifiers = dispatcher.listCatalogs(namespace);
      eventBus.dispatchEvent(
          new ListCatalogEvent(
              PrincipalUtils.getCurrentUserName(),
              namespace,
              nameIdentifiers != null ? nameIdentifiers.length : -1));
      return nameIdentifiers;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new ListCatalogFailureEvent(PrincipalUtils.getCurrentUserName(), e, namespace));
      throw e;
    }
  }

  @Override
  public Catalog[] listCatalogsInfo(Namespace namespace) throws NoSuchMetalakeException {
    return listCatalogsInfo(namespace, () -> dispatcher.listCatalogsInfo(namespace));
  }

  @Override
  public Catalog[] listCatalogsInfo(Namespace namespace, boolean includeProperties)
      throws NoSuchMetalakeException {
    return listCatalogsInfo(
        namespace, () -> dispatcher.listCatalogsInfo(namespace, includeProperties));
  }

  private Catalog[] listCatalogsInfo(Namespace namespace, Supplier<Catalog[]> listOperation) {
    eventBus.dispatchEvent(new ListCatalogPreEvent(PrincipalUtils.getCurrentUserName(), namespace));
    try {
      Catalog[] catalogs = listOperation.get();
      eventBus.dispatchEvent(
          new ListCatalogEvent(
              PrincipalUtils.getCurrentUserName(),
              namespace,
              catalogs != null ? catalogs.length : -1));
      return catalogs;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new ListCatalogFailureEvent(PrincipalUtils.getCurrentUserName(), e, namespace));
      throw e;
    }
  }

  @Override
  public Catalog loadCatalog(NameIdentifier ident) throws NoSuchCatalogException {
    eventBus.dispatchEvent(new LoadCatalogPreEvent(PrincipalUtils.getCurrentUserName(), ident));
    try {
      Catalog catalog = dispatcher.loadCatalog(ident);
      eventBus.dispatchEvent(
          new LoadCatalogEvent(
              PrincipalUtils.getCurrentUserName(), ident, new CatalogInfo(catalog)));
      return catalog;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new LoadCatalogFailureEvent(PrincipalUtils.getCurrentUserName(), ident, e));
      throw e;
    }
  }

  @Override
  public Catalog createCatalog(
      NameIdentifier ident,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties)
      throws NoSuchMetalakeException, CatalogAlreadyExistsException {
    return createCatalog(
        ident, type, provider, comment, properties, Collections.emptyMap(), Collections.emptyMap());
  }

  @Override
  public Catalog createCatalog(
      NameIdentifier ident,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties,
      Map<String, SecretBinding> secretBindings,
      Map<String, SecretReference> secretReferences)
      throws NoSuchMetalakeException, CatalogAlreadyExistsException {
    CatalogInfo catalogInfo =
        new CatalogInfo(ident.name(), type, provider, comment, properties, null);
    eventBus.dispatchEvent(
        new CreateCatalogPreEvent(PrincipalUtils.getCurrentUserName(), ident, catalogInfo));
    try {
      Catalog catalog =
          dispatcher.createCatalog(
              ident, type, provider, comment, properties, secretBindings, secretReferences);
      eventBus.dispatchEvent(
          new CreateCatalogEvent(
              PrincipalUtils.getCurrentUserName(), ident, new CatalogInfo(catalog)));
      return catalog;
    } catch (Exception e) {
      CatalogInfo createCatalogRequest =
          new CatalogInfo(ident.name(), type, provider, comment, properties, null);
      eventBus.dispatchEvent(
          new CreateCatalogFailureEvent(
              PrincipalUtils.getCurrentUserName(), ident, e, createCatalogRequest));
      throw e;
    }
  }

  @Override
  public Catalog alterCatalog(NameIdentifier ident, CatalogChange... changes)
      throws NoSuchCatalogException, IllegalArgumentException {
    eventBus.dispatchEvent(
        new AlterCatalogPreEvent(PrincipalUtils.getCurrentUserName(), ident, changes));
    try {
      Catalog catalog = dispatcher.alterCatalog(ident, changes);
      eventBus.dispatchEvent(
          new AlterCatalogEvent(
              PrincipalUtils.getCurrentUserName(), ident, changes, new CatalogInfo(catalog)));
      return catalog;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new AlterCatalogFailureEvent(PrincipalUtils.getCurrentUserName(), ident, e, changes));
      throw e;
    }
  }

  @Override
  public boolean dropCatalog(NameIdentifier ident, boolean force)
      throws NonEmptyEntityException, CatalogInUseException {
    eventBus.dispatchEvent(new DropCatalogPreEvent(PrincipalUtils.getCurrentUserName(), ident));
    try {
      boolean isExists = dispatcher.dropCatalog(ident, force);
      eventBus.dispatchEvent(
          new DropCatalogEvent(PrincipalUtils.getCurrentUserName(), ident, isExists));
      return isExists;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new DropCatalogFailureEvent(PrincipalUtils.getCurrentUserName(), ident, e));
      throw e;
    }
  }

  @Override
  public void testConnection(
      NameIdentifier ident,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties)
      throws Exception {
    CatalogInfo catalogInfo =
        new CatalogInfo(ident.name(), type, provider, comment, properties, null);
    dispatchTestConnection(
        ident,
        catalogInfo,
        null,
        () -> dispatcher.testConnection(ident, type, provider, comment, properties));
  }

  @Override
  public void testConnection(
      NameIdentifier ident,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties,
      Map<String, SecretBinding> secretBindings,
      Map<String, SecretReference> secretReferences)
      throws Exception {
    // Events carry only the non-secret properties; secret plaintext is never dispatched.
    CatalogInfo catalogInfo =
        new CatalogInfo(ident.name(), type, provider, comment, properties, null);
    dispatchTestConnection(
        ident,
        catalogInfo,
        null,
        () ->
            dispatcher.testConnection(
                ident, type, provider, comment, properties, secretBindings, secretReferences));
  }

  @Override
  public void testConnection(NameIdentifier ident) throws Exception {
    dispatchTestConnection(ident, null, null, () -> dispatcher.testConnection(ident));
  }

  @Override
  public void testConnection(NameIdentifier ident, CatalogChange... changes) throws Exception {
    dispatchTestConnection(ident, null, changes, () -> dispatcher.testConnection(ident, changes));
  }

  @Override
  public void enableCatalog(NameIdentifier ident)
      throws NoSuchCatalogException, CatalogNotInUseException {
    eventBus.dispatchEvent(new EnableCatalogPreEvent(PrincipalUtils.getCurrentUserName(), ident));
    try {
      dispatcher.enableCatalog(ident);
      eventBus.dispatchEvent(new EnableCatalogEvent(PrincipalUtils.getCurrentUserName(), ident));
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new EnableCatalogFailureEvent(PrincipalUtils.getCurrentUserName(), ident, e));
      throw e;
    }
  }

  @Override
  public void disableCatalog(NameIdentifier ident) throws NoSuchCatalogException {
    eventBus.dispatchEvent(new DisableCatalogPreEvent(PrincipalUtils.getCurrentUserName(), ident));
    try {
      dispatcher.disableCatalog(ident);
      eventBus.dispatchEvent(new DisableCatalogEvent(PrincipalUtils.getCurrentUserName(), ident));
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new DisableCatalogFailureEvent(PrincipalUtils.getCurrentUserName(), ident, e));
      throw e;
    }
  }

  private void dispatchTestConnection(
      NameIdentifier ident,
      @Nullable CatalogInfo catalogInfo,
      @Nullable CatalogChange[] changes,
      ConnectionTestAction action)
      throws Exception {
    String user = PrincipalUtils.getCurrentUserName();
    eventBus.dispatchEvent(new TestConnectionPreEvent(user, ident, catalogInfo, changes));
    try {
      action.run();
      eventBus.dispatchEvent(new TestConnectionEvent(user, ident, catalogInfo, changes));
    } catch (Exception e) {
      eventBus.dispatchEvent(new TestConnectionFailureEvent(user, ident, e, catalogInfo, changes));
      throw e;
    }
  }

  @FunctionalInterface
  private interface ConnectionTestAction {
    void run() throws Exception;
  }
}

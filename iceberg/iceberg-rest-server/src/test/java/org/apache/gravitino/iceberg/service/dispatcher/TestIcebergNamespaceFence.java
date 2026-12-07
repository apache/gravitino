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
package org.apache.gravitino.iceberg.service.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.iceberg.common.IcebergConfig;
import org.apache.gravitino.iceberg.service.CatalogWrapperForREST;
import org.apache.gravitino.iceberg.service.IcebergCatalogWrapperManager;
import org.apache.gravitino.listener.api.event.IcebergRequestContext;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.iceberg.Schema;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.stubbing.Answer;

/** Exercises independent executors backed by the same Gravitino store and Iceberg warehouse. */
class TestIcebergNamespaceFence extends TestJDBCBackend {
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
  @TempDir Path warehouse;

  @TestTemplate
  void ordinaryCreateWins() throws Exception {
    race(false, true);
  }

  @TestTemplate
  void namespaceDropWinsAgainstOrdinaryCreate() throws Exception {
    race(false, false);
  }

  @TestTemplate
  void stagedCommitWins() throws Exception {
    race(true, true);
  }

  @TestTemplate
  void namespaceDropWinsAgainstStagedCommit() throws Exception {
    race(true, false);
  }

  private void race(boolean staged, boolean createFirst) throws Exception {
    IcebergConfig config =
        new IcebergConfig(
            Map.of(
                IcebergConstants.CATALOG_BACKEND, "jdbc",
                IcebergConstants.URI, "jdbc:sqlite:" + warehouse.resolve("catalog.db"),
                IcebergConstants.WAREHOUSE, warehouse.toUri().toString(),
                IcebergConstants.GRAVITINO_JDBC_DRIVER, "org.sqlite.JDBC",
                IcebergConstants.ICEBERG_JDBC_USER, "test",
                IcebergConstants.ICEBERG_JDBC_PASSWORD, "test",
                IcebergConstants.ICEBERG_JDBC_INITIALIZE, "true"));
    SqlSessionFactory sessions = SqlSessionFactoryHelper.getInstance().getSqlSessionFactory();
    try (IcebergNamespaceFence firstFence = new IcebergNamespaceFence(sessions);
        IcebergNamespaceFence secondFence = new IcebergNamespaceFence(sessions);
        CatalogWrapperForREST tableCatalog = new CatalogWrapperForREST("catalog", config);
        CatalogWrapperForREST namespaceCatalog = new CatalogWrapperForREST("catalog", config)) {
      Namespace namespace = Namespace.of("db");
      TableIdentifier table = TableIdentifier.of(namespace, "orders");
      SupportsNamespaces namespaces = (SupportsNamespaces) namespaceCatalog.getCatalog();
      namespaces.createNamespace(namespace, Map.of("owner", "creator"));
      CatalogWrapperForREST tableReplica = spy(tableCatalog);
      CatalogWrapperForREST namespaceReplica = spy(namespaceCatalog);
      IcebergTableOperationExecutor create =
          new IcebergTableOperationExecutor(
              manager(tableReplica), Optional.empty(), Optional.of(firstFence));
      IcebergNamespaceOperationExecutor drop =
          new IcebergNamespaceOperationExecutor(
              manager(namespaceReplica), Optional.empty(), Optional.of(secondFence));
      IcebergRequestContext context = mock(IcebergRequestContext.class);
      when(context.catalogName()).thenReturn("catalog");
      when(context.userName()).thenReturn("creator");
      CreateTableRequest.Builder builder =
          CreateTableRequest.builder().withName(table.name()).withSchema(SCHEMA);
      Supplier<?> publish;
      if (staged) {
        UpdateTableRequest commit =
            new UpdateTableRequest(
                List.of(new UpdateRequirement.AssertTableDoesNotExist()),
                create
                    .createTable(context, namespace, builder.stageCreate().build())
                    .tableMetadata()
                    .changes());
        assertFalse(tableCatalog.getCatalog().tableExists(table));
        publish = () -> create.updateTable(context, table, commit);
      } else {
        CreateTableRequest request = builder.build();
        publish = () -> create.createTable(context, namespace, request);
      }
      Runnable remove = () -> drop.dropNamespace(context, namespace);
      CountDownLatch entered = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      Answer<Object> pause =
          invocation -> {
            entered.countDown();
            assertTrue(release.await(30, TimeUnit.SECONDS));
            return invocation.callRealMethod();
          };
      if (createFirst) {
        doAnswer(pause).when(tableReplica).namespaceExists(namespace);
      } else {
        doAnswer(pause).when(namespaceReplica).dropNamespace(namespace);
      }
      ExecutorService workers = Executors.newFixedThreadPool(2);
      try {
        Runnable publishTable = publish::get;
        Future<?> winner = workers.submit(createFirst ? publishTable : remove);
        assertTrue(entered.await(30, TimeUnit.SECONDS));
        CountDownLatch competitorStarted = new CountDownLatch(1);
        Future<?> loser =
            workers.submit(
                () -> {
                  competitorStarted.countDown();
                  (createFirst ? remove : publishTable).run();
                });
        assertTrue(competitorStarted.await(30, TimeUnit.SECONDS));
        assertThrows(TimeoutException.class, () -> loser.get(500, TimeUnit.MILLISECONDS));
        release.countDown();
        winner.get(30, TimeUnit.SECONDS);
        ExecutionException failure =
            assertThrows(ExecutionException.class, () -> loser.get(30, TimeUnit.SECONDS));
        if (createFirst) {
          assertInstanceOf(NamespaceNotEmptyException.class, failure.getCause());
          assertEquals("creator", namespaces.loadNamespaceMetadata(namespace).get("owner"));
        } else {
          assertInstanceOf(NoSuchNamespaceException.class, failure.getCause());
        }
        assertEquals(createFirst, namespaceCatalog.namespaceExists(namespace));
        assertEquals(createFirst, namespaceCatalog.getCatalog().tableExists(table));
      } finally {
        release.countDown();
        workers.shutdownNow();
      }
    }
  }

  private IcebergCatalogWrapperManager manager(CatalogWrapperForREST replica) {
    IcebergCatalogWrapperManager manager = mock(IcebergCatalogWrapperManager.class);
    when(manager.getCatalogWrapper("catalog")).thenReturn(replica);
    return manager;
  }
}

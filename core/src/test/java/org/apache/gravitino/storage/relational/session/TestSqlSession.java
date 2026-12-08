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

package org.apache.gravitino.storage.relational.session;

import static org.apache.gravitino.Configs.DEFAULT_ENTITY_RELATIONAL_STORE;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_USER;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_STORE;
import static org.apache.gravitino.Configs.ENTITY_STORE;
import static org.apache.gravitino.Configs.RELATIONAL_ENTITY_STORE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.commons.io.FileUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.storage.relational.mapper.CatalogMetaMapper;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.TransactionIsolationLevel;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestSqlSession {
  private static final String MYSQL_STORE_PATH =
      "/tmp/gravitino_test_entityStore_" + UUID.randomUUID().toString().replace("-", "");
  private static final String DB_DIR = MYSQL_STORE_PATH + "/testdb";

  private static Config config;

  @BeforeAll
  public static void setUp() {
    File dir = new File(DB_DIR);
    if (dir.exists() || !dir.isDirectory()) {
      dir.delete();
    }
    dir.mkdirs();

    config = Mockito.mock(Config.class);
    Mockito.when(config.get(ENTITY_STORE)).thenReturn(RELATIONAL_ENTITY_STORE);
    Mockito.when(config.get(ENTITY_RELATIONAL_STORE)).thenReturn(DEFAULT_ENTITY_RELATIONAL_STORE);
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_URL))
        .thenReturn(String.format("jdbc:h2:%s;DB_CLOSE_DELAY=-1;MODE=MYSQL", DB_DIR));
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_USER)).thenReturn("root");
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD)).thenReturn("123");
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER)).thenReturn("org.h2.Driver");
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS)).thenReturn(100);
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS)).thenReturn(10);
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS)).thenReturn(1000L);
  }

  @BeforeEach
  public void init() {
    SqlSessionFactoryHelper.getInstance().init(config);
  }

  @AfterEach
  public void cleanUp() {
    SqlSessionFactoryHelper.getInstance().close();
  }

  @AfterAll
  public static void tearDown() throws IOException {
    File dir = new File(DB_DIR);
    if (dir.exists()) {
      FileUtils.deleteDirectory(FileUtils.getFile(DB_DIR));
    }

    Files.delete(Paths.get(MYSQL_STORE_PATH));

    SqlSessionFactoryHelper.getInstance().close();
  }

  @Test
  public void testGetInstance() {
    SqlSessionFactoryHelper instance = SqlSessionFactoryHelper.getInstance();
    assertNotNull(instance);
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testInit() throws SQLException {
    SqlSessionFactoryHelper.getInstance().close();
    SqlSessionFactoryHelper.getInstance().init(config);
    assertNotNull(SqlSessionFactoryHelper.getInstance().getSqlSessionFactory());
    BasicDataSource dataSource =
        (BasicDataSource)
            SqlSessionFactoryHelper.getInstance()
                .getSqlSessionFactory()
                .getConfiguration()
                .getEnvironment()
                .getDataSource();
    assertEquals("org.h2.Driver", dataSource.getDriverClassName());
    assertEquals(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_URL), dataSource.getUrl());
    assertEquals(10, dataSource.getMaxIdle());
    assertEquals(5, dataSource.getMinIdle());
    assertEquals(Duration.ofSeconds(30).toMillis(), dataSource.getMinEvictableIdleTimeMillis());
  }

  @Test
  public void testConfiguredMaxIdleAndPoolCap() {
    SqlSessionFactoryHelper.getInstance().close();
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS)).thenReturn(64);
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS)).thenReturn(40);
    try {
      SqlSessionFactoryHelper.getInstance().init(config);
      BasicDataSource dataSource =
          (BasicDataSource)
              SqlSessionFactoryHelper.getInstance()
                  .getSqlSessionFactory()
                  .getConfiguration()
                  .getEnvironment()
                  .getDataSource();
      assertEquals(40, dataSource.getMaxTotal());
      assertEquals(40, dataSource.getMaxIdle());
    } finally {
      Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS)).thenReturn(10);
      Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS)).thenReturn(100);
    }
  }

  @Test
  public void testMinIdleCappedByMaxIdle() {
    SqlSessionFactoryHelper.getInstance().close();
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS)).thenReturn(3);
    try {
      SqlSessionFactoryHelper.getInstance().init(config);
      BasicDataSource dataSource =
          (BasicDataSource)
              SqlSessionFactoryHelper.getInstance()
                  .getSqlSessionFactory()
                  .getConfiguration()
                  .getEnvironment()
                  .getDataSource();
      assertEquals(3, dataSource.getMaxIdle());
      assertEquals(3, dataSource.getMinIdle());
    } finally {
      Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS)).thenReturn(10);
    }
  }

  @Test
  public void testUnlimitedPoolStillLimitsIdleConnections() {
    SqlSessionFactoryHelper.getInstance().close();
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS)).thenReturn(-1);
    try {
      SqlSessionFactoryHelper.getInstance().init(config);
      BasicDataSource dataSource =
          (BasicDataSource)
              SqlSessionFactoryHelper.getInstance()
                  .getSqlSessionFactory()
                  .getConfiguration()
                  .getEnvironment()
                  .getDataSource();
      assertEquals(-1, dataSource.getMaxTotal());
      assertEquals(10, dataSource.getMaxIdle());
    } finally {
      Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS)).thenReturn(100);
    }
  }

  @Test
  public void testGetSqlSessionFactoryWithoutInit() {
    SqlSessionFactoryHelper.getInstance().close();
    assertThrows(
        IllegalStateException.class,
        () -> SqlSessionFactoryHelper.getInstance().getSqlSessionFactory());
  }

  @Test
  public void testOpenAndCloseSqlSession() {
    assertFalse(SqlSessions.hasActiveSession());
    SqlSession session = SqlSessions.getSqlSession();
    assertNotNull(session);
    assertTrue(SqlSessions.hasActiveSession());
    assertEquals(1, SqlSessions.getSessionCount());
    SqlSessions.closeSqlSession();
    assertFalse(SqlSessions.hasActiveSession());
    assertNull(SqlSessions.getSessions().get());
    assertEquals(0, SqlSessions.getSessionCount());
  }

  @Test
  public void testCloseListenerOutOfMemoryIsRecordedAndCommitSucceeds() {
    AtomicReference<Throwable> recorded = new AtomicReference<>();
    SqlSessions.setCloseFailureRecorder(recorded::set);
    Runnable listener =
        () -> {
          throw new OutOfMemoryError("metaspace");
        };
    SqlSessions.addClosedListener(listener);
    try {
      SessionUtils.beginTransaction();
      SessionUtils.commitTransaction();
      assertFalse(SessionUtils.isInTransaction());
      assertInstanceOf(OutOfMemoryError.class, recorded.get());
      assertEquals("metaspace", recorded.get().getMessage());
    } finally {
      SqlSessions.removeClosedListener(listener);
      SqlSessions.setCloseFailureRecorder(null);
    }
  }

  @Test
  public void testNestedSnapshotPreservesOuterSession() {
    SqlSessions.readSnapshot(
        () -> {
          SqlSession outer = SqlSessions.getSessions().get();
          assertThrows(
              IllegalStateException.class,
              () ->
                  SqlSessions.readSnapshot(
                      () -> {
                        throw new AssertionError("Nested read ran");
                      }));
          assertSame(outer, SqlSessions.getSessions().get());
          assertEquals(1, SqlSessions.getSessionCount());
          return null;
        });
    assertFalse(SqlSessions.hasActiveSession());
  }

  @Test
  public void testSnapshotPreservesReadFailureWhenRollbackFails() {
    SqlSessionFactoryHelper helper = Mockito.mock(SqlSessionFactoryHelper.class);
    SqlSessionFactory factory = Mockito.mock(SqlSessionFactory.class);
    SqlSession session = Mockito.mock(SqlSession.class);
    Mockito.when(helper.getSqlSessionFactory()).thenReturn(factory);
    Mockito.when(factory.getConfiguration()).thenReturn(new Configuration());
    Mockito.when(factory.openSession(TransactionIsolationLevel.REPEATABLE_READ))
        .thenReturn(session);
    IllegalStateException rollbackFailure = new IllegalStateException("rollback failed");
    Mockito.doThrow(rollbackFailure).when(session).rollback(true);
    IllegalArgumentException readFailure = new IllegalArgumentException("read failed");
    try (MockedStatic<SqlSessionFactoryHelper> helpers =
        Mockito.mockStatic(SqlSessionFactoryHelper.class)) {
      helpers.when(SqlSessionFactoryHelper::getInstance).thenReturn(helper);
      assertSame(
          readFailure,
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SqlSessions.readSnapshot(
                      () -> {
                        throw readFailure;
                      })));
      assertEquals(1, readFailure.getSuppressed().length);
      assertSame(rollbackFailure, readFailure.getSuppressed()[0]);
      Mockito.verify(session).close();
      assertFalse(SqlSessions.hasActiveSession());
      assertEquals(0, SqlSessions.getSessionCount());
    }
  }

  /** An unsuccessful fresh-read acquisition cannot release the caller's existing session. */
  @Test
  public void testFreshReadAcquisitionFailurePreservesOuterSession() {
    SqlSession outer = SqlSessions.getSqlSession();
    ThreadLocal<SqlSession> context = SqlSessions.getSessions();
    IllegalStateException failure = new IllegalStateException("session acquisition failed");
    try (MockedStatic<SqlSessions> sessions = Mockito.mockStatic(SqlSessions.class)) {
      sessions.when(SqlSessions::getSqlSession).thenThrow(failure);
      sessions.when(SqlSessions::closeSqlSession).thenCallRealMethod();
      sessions.when(SqlSessions::getSessionCount).thenCallRealMethod();
      assertSame(
          failure,
          assertThrows(
              IllegalStateException.class,
              () -> SessionUtils.getWithoutCommitFresh(CatalogMetaMapper.class, mapper -> null)));
      assertSame(outer, context.get());
      assertEquals(1, SqlSessions.getSessionCount());
      sessions.verify(SqlSessions::closeSqlSession, Mockito.never());
    } finally {
      SqlSessions.rollbackAndCloseSqlSession();
    }
  }

  @Test
  public void testRollbackOnlyAppliesToOutermostCommit() {
    RuntimeException failure = new IllegalStateException("Savepoint recovery failed");
    Runnable rolledBack = Mockito.mock(Runnable.class);
    Runnable committed = Mockito.mock(Runnable.class);
    SessionUtils.beginTransaction();
    try {
      SqlSessions.afterCommit(rolledBack);
      SessionUtils.doMultipleWithCommit(() -> SqlSessions.markRollbackOnly(failure));
      assertTrue(SessionUtils.isInTransaction());
      var rejected = assertThrows(IllegalStateException.class, SessionUtils::commitTransaction);
      assertSame(failure, rejected.getCause());
    } finally {
      SessionUtils.rollbackTransaction();
    }
    assertFalse(SessionUtils.isInTransaction());
    SessionUtils.beginTransaction();
    SqlSessions.afterCommit(committed);
    SessionUtils.commitTransaction();
    Mockito.verifyNoInteractions(rolledBack);
    Mockito.verify(committed).run();
  }

  @Test
  public void testOpenAndCommitAndCloseSqlSession() {
    SqlSession session = SqlSessions.getSqlSession();
    assertNotNull(session);
    assertEquals(1, SqlSessions.getSessionCount());
    SqlSessions.commitAndCloseSqlSession();
    assertNull(SqlSessions.getSessions().get());
    assertEquals(0, SqlSessions.getSessionCount());
  }

  @Test
  public void testOpenAndRollbackAndCloseSqlSession() {
    SqlSession session = SqlSessions.getSqlSession();
    assertNotNull(session);
    assertEquals(1, SqlSessions.getSessionCount());
    SqlSessions.rollbackAndCloseSqlSession();
    assertNull(SqlSessions.getSessions().get());
    assertEquals(0, SqlSessions.getSessionCount());
  }

  @Test
  public void testRepeatedRollbackClosesNestedSessions() {
    SqlSessions.getSqlSession();
    SqlSessions.getSqlSession();
    assertEquals(2, SqlSessions.getSessionCount());
    while (SqlSessions.hasActiveSession()) {
      SqlSessions.rollbackAndCloseSqlSession();
    }
    assertFalse(SqlSessions.hasActiveSession());
    assertEquals(0, SqlSessions.getSessionCount());
  }
}

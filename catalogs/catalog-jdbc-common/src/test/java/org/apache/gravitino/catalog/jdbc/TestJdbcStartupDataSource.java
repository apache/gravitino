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
package org.apache.gravitino.catalog.jdbc;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestJdbcStartupDataSource {
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testOverlappingBorrows(boolean fail) throws Exception {
    DataSource pool = mock(DataSource.class);
    JdbcStartupDataSource source = new JdbcStartupDataSource(pool);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    Connection firstConnection = mock(Connection.class);
    Connection nextConnection = mock(Connection.class);
    when(pool.getConnection())
        .thenAnswer(
            invocation -> {
              started.countDown();
              Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
              if (fail) {
                throw new SQLException("unreachable", "08001", 42);
              }
              return firstConnection;
            })
        .thenReturn(nextConnection);

    FutureTask<Connection> first = new FutureTask<>(source::getConnection);
    FutureTask<Connection> second = new FutureTask<>(source::getConnection);
    Thread waiter = new Thread(second);
    new Thread(first).start();
    try {
      Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
      waiter.start();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (waiter.getState() != Thread.State.WAITING
          && waiter.isAlive()
          && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      Assertions.assertEquals(Thread.State.WAITING, waiter.getState());
    } finally {
      release.countDown();
    }
    if (fail) {
      assertConnectionFailure(first);
      assertConnectionFailure(second);
      verify(pool, times(1)).getConnection();
      Assertions.assertSame(nextConnection, source.getConnection());
    } else {
      Assertions.assertSame(firstConnection, first.get(5, TimeUnit.SECONDS));
      Assertions.assertSame(nextConnection, second.get(5, TimeUnit.SECONDS));
    }
    verify(pool, times(2)).getConnection();
  }

  private static void assertConnectionFailure(FutureTask<Connection> result) {
    ExecutionException error =
        Assertions.assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
    SQLException sql = Assertions.assertInstanceOf(SQLException.class, error.getCause());
    Assertions.assertEquals("08001", sql.getSQLState());
    Assertions.assertEquals(42, sql.getErrorCode());
  }
}

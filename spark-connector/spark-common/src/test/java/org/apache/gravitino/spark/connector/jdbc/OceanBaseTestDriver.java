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

package org.apache.gravitino.spark.connector.jdbc;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;
import org.postgresql.Driver;

/** Routes the test OceanBase URL to a local database while keeping Spark's dialect lookup. */
public final class OceanBaseTestDriver extends Driver {
  static final String H2_URL = "jdbc:h2:mem:ob_scan;MODE=MySQL;QUERY_STATISTICS=TRUE";

  /** Accepts only the URL used by the filtered scan test. */
  @Override
  public boolean acceptsURL(String url) {
    return "jdbc:oceanbase://localhost:2883".equals(url);
  }

  /** Opens the in-memory test database for schema discovery and executor scans. */
  @Override
  public Connection connect(String url, Properties info) throws SQLException {
    return acceptsURL(url) ? DriverManager.getConnection(H2_URL) : null;
  }
}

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

package org.apache.gravitino.spark.connector.jdbc.doris;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.gravitino.spark.connector.jdbc.SparkJdbcTable;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCScanBuilder;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/** Read-only view of a validated Spark JDBC table for the specialized Doris path. */
final class DorisReadOnlyTable35 implements Table, SupportsRead {

  private final SparkJdbcTable jdbcTable;
  @Nullable private final Function<JDBCScanBuilder, ScanBuilder> nativeScan;

  DorisReadOnlyTable35(SparkJdbcTable jdbcTable) {
    this(jdbcTable, null);
  }

  DorisReadOnlyTable35(
      SparkJdbcTable jdbcTable, @Nullable Function<JDBCScanBuilder, ScanBuilder> nativeScan) {
    this.jdbcTable = jdbcTable;
    this.nativeScan = nativeScan;
  }

  @Override
  public String name() {
    return jdbcTable.name();
  }

  @Override
  @SuppressWarnings("deprecation")
  public StructType schema() {
    return jdbcTable.schema();
  }

  @Override
  public Map<String, String> properties() {
    return jdbcTable.properties();
  }

  @Override
  public Set<TableCapability> capabilities() {
    return Collections.singleton(TableCapability.BATCH_READ);
  }

  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
    DorisPropertiesConverter35.validateReadOptions(options, nativeScan != null);
    JDBCScanBuilder jdbc = jdbcTable.newScanBuilder(options);
    return nativeScan == null ? jdbc : nativeScan.apply(jdbc);
  }
}

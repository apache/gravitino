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

import java.util.regex.Pattern;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SparkJdbcTypeConverter extends SparkTypeConverter {

  private static final Logger LOG = LoggerFactory.getLogger(SparkJdbcTypeConverter.class);
  // MySQL-compatible catalogs retain BINARY(n) as an external type to preserve its DDL width.
  private static final Pattern NATIVE_BINARY = Pattern.compile("(?i)binary\\([0-9]+\\)");

  private final boolean useTimestampNtz;

  /** Creates a converter retaining the existing JDBC timestamp mapping. */
  public SparkJdbcTypeConverter() {
    this(false);
  }

  /**
   * Creates a converter with provider-specific timestamp handling.
   *
   * <p>When {@code useTimestampNtz} is true, the Spark JDBC reader of the same catalog must also
   * use {@code preferTimestampNTZ=true}. Otherwise the table schema and the scanned rows use
   * different timestamp types.
   *
   * @param useTimestampNtz whether zone-free timestamps use Spark TimestampNTZType
   */
  public SparkJdbcTypeConverter(boolean useTimestampNtz) {
    this.useTimestampNtz = useTimestampNtz;
  }

  @Override
  public DataType toSparkType(Type gravitinoType) {
    if (gravitinoType instanceof Types.VarCharType
        || gravitinoType instanceof Types.FixedCharType) {
      // Match the JDBC reader. CharType adds a padding projection that hides the table
      // relation from Spark's DELETE capability check.
      return DataTypes.StringType;
    } else if (gravitinoType instanceof Types.TimeType) {
      // Use the JDBC reader's concrete representation when the table schema is available.
      return DataTypes.TimestampType;
    } else if (gravitinoType instanceof Types.ExternalType) {
      String catalogString = ((Types.ExternalType) gravitinoType).catalogString();
      if (NATIVE_BINARY.matcher(catalogString).matches()) {
        return DataTypes.BinaryType;
      }
      // An external type carries a source type that Gravitino cannot represent, such as an
      // unconstrained PostgreSQL numeric. Reading it as a string keeps an unmapped type from
      // failing the type conversion of the whole table.
      LOG.warn("Reading type {} as a string, Gravitino cannot represent it", catalogString);
      return DataTypes.StringType;
    } else if (gravitinoType instanceof Types.TimestampType && !useTimestampNtz) {
      // Both timestamp flavors map to TimestampType, never TimestampNTZType: the MySQL dialect only
      // pushes TimestampType literals down correctly, and NTZ literals produce invalid SQL.
      return DataTypes.TimestampType;
    } else if (gravitinoType instanceof Types.FixedType) {
      // A fixed-length binary column (for example SQL Server binary(n)) has no bounded Spark type,
      // so read it as BinaryType, the same type Spark reads a JDBC BINARY column as. The mapping is
      // one-way: the fixed length is not representable in Spark and is not carried back. Without
      // this, a table with such a column cannot be described or read through Spark.
      return DataTypes.BinaryType;
    } else {
      return super.toSparkType(gravitinoType);
    }
  }
}

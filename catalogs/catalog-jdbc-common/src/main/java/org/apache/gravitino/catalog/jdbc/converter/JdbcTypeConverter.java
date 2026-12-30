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
package org.apache.gravitino.catalog.jdbc.converter;

import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.gravitino.connector.DataTypeConverter;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;

public abstract class JdbcTypeConverter
    implements DataTypeConverter<String, JdbcTypeConverter.JdbcTypeBean> {

  public static final String DATE = "date";
  public static final String TIME = "time";
  public static final String TIMESTAMP = "timestamp";
  public static final String VARCHAR = "varchar";
  public static final String TEXT = "text";

  /**
   * Preserves native decimals that Gravitino cannot represent without losing precision.
   *
   * @param name native decimal type name
   * @param precision JDBC column size, or zero or null for unconstrained values
   * @param scale JDBC decimal digits, defaulting to zero if absent
   * @return the decimal type or its native external representation
   */
  protected static Type decimalOrExternal(
      String name, @Nullable Integer precision, @Nullable Integer scale) {
    if (precision == null || precision <= 0) {
      return Types.ExternalType.of(name);
    }
    int digits = scale == null ? 0 : scale;
    if (precision > 38 || digits < 0 || digits > precision) {
      return Types.ExternalType.of(name + "(" + precision + "," + digits + ")");
    }
    return Types.DecimalType.of(precision, digits);
  }

  public static class JdbcTypeBean {
    /** Data type name. */
    private String typeName;

    /** Column size. For example: 20 in varchar (20) and 10 in decimal (10,2). */
    private Integer columnSize;

    /** Scale. For example: 2 in decimal (10,2). */
    private Integer scale;

    private Integer datetimePrecision;

    public JdbcTypeBean(String typeName) {
      this.typeName = typeName;
    }

    public String getTypeName() {
      return typeName;
    }

    public void setTypeName(String typeName) {
      this.typeName = typeName;
    }

    public Integer getColumnSize() {
      return columnSize;
    }

    public void setColumnSize(Integer columnSize) {
      this.columnSize = columnSize;
    }

    public Integer getScale() {
      return scale;
    }

    public void setScale(Integer scale) {
      this.scale = scale;
    }

    public Integer getDatetimePrecision() {
      return datetimePrecision;
    }

    public void setDatetimePrecision(Integer datetimePrecision) {
      this.datetimePrecision = datetimePrecision;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (!(o instanceof JdbcTypeBean)) return false;
      JdbcTypeBean typeBean = (JdbcTypeBean) o;
      return Objects.equals(typeName, typeBean.typeName)
          && Objects.equals(columnSize, typeBean.columnSize)
          && Objects.equals(scale, typeBean.scale)
          && Objects.equals(datetimePrecision, typeBean.datetimePrecision);
    }

    @Override
    public int hashCode() {
      return Objects.hash(typeName, columnSize, scale, datetimePrecision);
    }

    @Override
    public String toString() {
      return "JdbcTypeBean{"
          + "typeName='"
          + typeName
          + '\''
          + ", columnSize='"
          + columnSize
          + '\''
          + ", scale='"
          + scale
          + '\''
          + ", datetimePrecision='"
          + datetimePrecision
          + '\''
          + '}';
    }
  }

  /**
   * Formats a character type after validating the length supported by the target catalog.
   *
   * @param name SQL type name
   * @param length requested length
   * @param maxLength inclusive upper bound
   * @return the SQL column type
   */
  protected static String characterType(String name, int length, int maxLength) {
    if (length < 1 || length > maxLength) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid %s(%d): length must be between 1 and %d", name, length, maxLength));
    }
    return name + "(" + length + ")";
  }
}

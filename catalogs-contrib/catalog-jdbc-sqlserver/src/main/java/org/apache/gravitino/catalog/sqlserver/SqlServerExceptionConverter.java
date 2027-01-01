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
package org.apache.gravitino.catalog.sqlserver;

import java.sql.SQLException;
import org.apache.gravitino.catalog.jdbc.converter.JdbcExceptionConverter;
import org.apache.gravitino.exceptions.BadRequestException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;

final class SqlServerExceptionConverter extends JdbcExceptionConverter {
  @Override
  public GravitinoRuntimeException toGravitinoException(SQLException error) {
    String message = error.getMessage();
    return switch (error.getErrorCode()) {
      case 208, 3701, 4902 -> new NoSuchTableException(error, "%s", message);
      case 2714 -> new TableAlreadyExistsException(error, "%s", message);
      case 3729 -> new NonEmptySchemaException(error, "%s", message);
      case 229, 262 -> new ForbiddenException(error, "%s", message);
      case 245, 248, 515, 547, 2601, 2627, 2628, 2705, 446, 448, 5074, 4922, 8114, 8115, 8152 ->
          new BadRequestException(error, "%s", message);
      default -> new GravitinoRuntimeException(error, "%s", message);
    };
  }
}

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
package org.apache.gravitino.hive.client;

import java.lang.reflect.InvocationTargetException;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.gravitino.exceptions.AlreadyExistsException;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchPartitionException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.PartitionAlreadyExistsException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.utils.ExceptionMessages;

/**
 * Utility class to convert Hive exceptions to Gravitino exceptions. This class handles various
 * types of exceptions that can be thrown by Hive Metastore operations, including:
 *
 * <ul>
 *   <li>Reflection exceptions (InvocationTargetException)
 *   <li>Hive Metastore exceptions (e.g., AlreadyExistsException, NoSuchObjectException,
 *       InvalidOperationException, MetaException)
 *   <li>Hive Thrift exceptions (TException)
 *   <li>Other runtime exceptions
 * </ul>
 */
public class HiveExceptionConverter {

  private enum TargetType {
    TABLE,
    SCHEMA,
    PARTITION,
    CATALOG,
    OTHER
  }

  /** Represents the target Hive object (name + type) associated with an operation. */
  public static final class ExceptionTarget {
    private final String name;
    private final TargetType type;

    private ExceptionTarget(String name, TargetType type) {
      this.name = name;
      this.type = type;
    }

    public static ExceptionTarget table(String name) {
      return new ExceptionTarget(name, TargetType.TABLE);
    }

    public static ExceptionTarget schema(String name) {
      return new ExceptionTarget(name, TargetType.SCHEMA);
    }

    public static ExceptionTarget catalog(String name) {
      return new ExceptionTarget(name, TargetType.CATALOG);
    }

    public static ExceptionTarget partition(String name) {
      return new ExceptionTarget(name, TargetType.PARTITION);
    }

    public static ExceptionTarget other(String name) {
      return new ExceptionTarget(name, TargetType.OTHER);
    }

    public String name() {
      return name;
    }

    public TargetType type() {
      return type;
    }
  }

  private static final Set<String> NO_SUCH_EXCEPTION_SET =
      Set.of(
          "NoSuchObjectException",
          "UnknownTableException",
          "UnknownDBException",
          "UnknownPartitionException",
          "InvalidObjectException",
          "InvalidPartitionException");

  private HiveExceptionConverter() {}

  /**
   * Converts a generic exception to a Gravitino exception with a target Hive object.
   *
   * @param e The exception to convert
   * @param target The Hive object related to the operation (table, partition, schema, etc.)
   * @return A Gravitino exception
   */
  public static RuntimeException toGravitinoException(Exception e, ExceptionTarget target) {
    Throwable cause = unwrapException(e);
    return convertException(cause, target);
  }

  /**
   * Unwraps nested exceptions, especially InvocationTargetException from reflection calls.
   *
   * @param e The exception to unwrap
   * @return The unwrapped exception
   */
  private static Throwable unwrapException(Exception e) {
    Throwable cause = e;
    if (e instanceof InvocationTargetException) {
      InvocationTargetException ite = (InvocationTargetException) e;
      cause = ite.getTargetException();
      if (cause == null) {
        cause = e;
      }
    }
    return cause;
  }

  /**
   * Converts the exception to the appropriate Gravitino exception based on its type.
   *
   * @param cause The exception cause
   * @param target The target Hive object of the operation
   * @return A Gravitino exception
   */
  private static RuntimeException convertException(Throwable cause, ExceptionTarget target) {
    if (cause instanceof RuntimeException && cause.getCause() instanceof Exception) {
      return toGravitinoException((Exception) cause.getCause(), target);
    }

    String message = cause.getMessage();
    String lowerMessage = message != null ? message.toLowerCase(Locale.ROOT) : "";
    String exceptionClassName = cause.getClass().getSimpleName();

    if (exceptionClassName.contains("AlreadyExistsException")) {
      return toAlreadyExistsException(cause, target, message);
    }

    if (NO_SUCH_EXCEPTION_SET.contains(exceptionClassName)) {
      return toNoSuchObjectException(cause, target, message);
    }

    if (exceptionClassName.contains("InvalidOperationException")) {
      if (isNonEmptySchemaMessage(lowerMessage)) {
        return new NonEmptySchemaException(
            cause, "Hive schema %s is not empty in Hive Metastore", target.name());
      }
      return new IllegalArgumentException(cause.getMessage(), cause);
    }

    if (exceptionClassName.contains("MetaException")
        && lowerMessage.contains("type expected")
        && lowerMessage.contains("<derived from deserializer>")) {
      return new GravitinoRuntimeException(
          cause,
          "Hive Metastore cannot alter table %s while preserving its SerDe-derived storage schema. "
              + "The HMS server's column type compatibility check cannot parse "
              + "<derived from deserializer>. Ask the metastore administrator to evaluate "
              + "hive.metastore.disallow.incompatible.col.type.changes=false on the HMS server; "
              + "this disables column type compatibility checks for all tables.",
          target.name());
    }

    if (exceptionClassName.contains("MetaException")) {
      if (lowerMessage.contains("invalid partition key")) {
        return new NoSuchPartitionException(
            cause, "Hive partition %s does not exist in Hive Metastore", target.name());
      }
    }

    if (exceptionClassName.contains("TException")) {
      if (lowerMessage.contains("already exists")) {
        return toAlreadyExistsException(cause, target, message);
      }
      if (isNotFoundKeyword(lowerMessage)) {
        return toNoSuchObjectException(cause, target, message);
      }
      if (isNonEmptySchemaMessage(lowerMessage)) {
        return new NonEmptySchemaException(
            cause, "Hive schema %s is not empty in Hive Metastore", target.name());
      }
    }

    // Schema-resolution messages include table names, which may contain connection keywords.
    if (lowerMessage.startsWith(
            "hive metastore did not resolve serde-derived column types for table ")
        && (exceptionClassName.equals("MetaException")
            || cause instanceof IllegalArgumentException)) {
      return cause instanceof IllegalArgumentException
          ? (IllegalArgumentException) cause
          : new GravitinoRuntimeException(cause, message);
    }

    if (isConnectionKeyword(lowerMessage) || exceptionClassName.contains("TransportException")) {
      return new ConnectionFailedException(
          cause,
          "%s",
          ExceptionMessages.withCause(
              "Failed to connect to Hive Metastore: " + target.name(), cause));
    }

    if (cause instanceof RuntimeException) {
      return (RuntimeException) cause;
    }
    return new GravitinoRuntimeException(cause, message);
  }

  private static boolean isNotFoundKeyword(String lowerMessage) {
    return Stream.of("does not exist", "not found", "no such", "there is no")
        .anyMatch(lowerMessage::contains);
  }

  private static boolean isConnectionKeyword(String lowerMessage) {
    return Stream.of("connection", "connect", "timeout", "network")
        .anyMatch(lowerMessage::contains);
  }

  private static boolean isNonEmptySchemaMessage(String lowerMessage) {
    return (lowerMessage.contains("non-empty") || lowerMessage.contains("not empty"))
        && (lowerMessage.contains("schema") || lowerMessage.contains("database"));
  }

  private static RuntimeException toAlreadyExistsException(
      Throwable cause, ExceptionTarget target, String rawMessage) {
    TargetType objectType = target.type();
    return switch (objectType) {
      case PARTITION ->
          new PartitionAlreadyExistsException(
              cause, "Hive partition %s already exists in Hive Metastore", target.name());
      case TABLE ->
          new TableAlreadyExistsException(
              cause, "Hive table %s already exists in Hive Metastore", target.name());
      case SCHEMA ->
          new SchemaAlreadyExistsException(
              cause, "Hive schema %s already exists in Hive Metastore", target.name());
      default -> new AlreadyExistsException(cause, "%s", rawMessage);
    };
  }

  private static RuntimeException toNoSuchObjectException(
      Throwable cause, ExceptionTarget target, String rawMessage) {
    return switch (target.type()) {
      case PARTITION ->
          new NoSuchPartitionException(
              cause, "Hive partition %s does not exist in Hive Metastore", target.name());
      case TABLE ->
          new NoSuchTableException(
              cause, "Hive table %s does not exist in Hive Metastore", target.name());
      case SCHEMA ->
          new NoSuchSchemaException(
              cause, "Hive schema %s does not exist in Hive Metastore", target.name());
      default -> new NoSuchEntityException(cause, "%s", rawMessage);
    };
  }
}

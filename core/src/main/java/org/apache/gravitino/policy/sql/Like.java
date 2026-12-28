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
package org.apache.gravitino.policy.sql;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

/** A case-sensitive fixed-prefix SQL LIKE predicate. */
public final class Like extends SqlExpression {
  private final String prefix;
  @Nullable private final String escape;

  Like(SqlExpression operand, Literal pattern) {
    this(operand, pattern, null, pattern.value().substring(0, pattern.value().length() - 1));
  }

  Like(SqlExpression operand, Literal pattern, @Nullable String escape, String prefix) {
    super(Arrays.asList(operand, pattern));
    this.escape = escape;
    this.prefix = prefix;
  }

  /**
   * Returns the source operand.
   *
   * @return the source operand
   */
  public SqlExpression operand() {
    return children().get(0);
  }

  /**
   * Returns the literal prefix pattern.
   *
   * @return the literal prefix pattern
   */
  public Literal pattern() {
    return (Literal) children().get(1);
  }

  /**
   * Returns the decoded literal prefix without the trailing wildcard.
   *
   * @return the literal prefix
   */
  public String prefix() {
    return prefix;
  }

  /**
   * Returns the explicitly specified SQL escape character.
   *
   * @return the escape character, or null when none was specified
   */
  @Nullable
  public String escape() {
    return escape;
  }

  /** {@inheritDoc} */
  @Override
  public boolean equals(Object other) {
    return other instanceof Like && sameContents((Like) other);
  }

  @Override
  List<?> attributes() {
    return escape == null ? Collections.emptyList() : Collections.singletonList(escape);
  }
}

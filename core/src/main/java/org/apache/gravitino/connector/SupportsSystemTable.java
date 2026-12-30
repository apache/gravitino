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
package org.apache.gravitino.connector;

import java.util.Optional;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.Evolving;

/**
 * A server-internal, connector-side capability for catalogs that expose virtual system or branch
 * tables derived from an owning base table (for example, Paimon's {@code <table>$files}, {@code
 * <table>$snapshots}, {@code <table>$ro}, {@code <table>$audit_log}, and {@code <table>$branch_*}).
 *
 * <p>When a catalog resolves a requested table identifier to a base table:
 *
 * <ul>
 *   <li>Authorization evaluates privileges against the base table identifier instead of the system
 *       table name.
 *   <li>Loading or checking existence of the system table does not import it as a separate {@code
 *       TableEntity} in the entity store.
 * </ul>
 *
 * <p>Implementations must be side-effect free and must not throw on malformed or unknown names
 * (returning {@link Optional#empty()} instead).
 */
@Evolving
public interface SupportsSystemTable {

  /**
   * Resolves a system (or branch) table identifier to its owning base table identifier.
   *
   * @param tableIdent The requested table identifier ({@code metalake.catalog.schema.table}).
   * @return The owning base table identifier ({@code metalake.catalog.schema.baseTable}), or {@link
   *     Optional#empty()} if {@code tableIdent} is a normal table.
   */
  Optional<NameIdentifier> resolveBaseTable(NameIdentifier tableIdent);
}

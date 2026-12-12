/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */
package org.apache.gravitino.connector;

import javax.annotation.Nullable;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.Evolving;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.rel.TableCatalog;

/**
 * A server-internal, optional connector capability that reports the physical identity of a table in
 * the underlying source, such as a table OID or a table UUID.
 *
 * <p>Gravitino tells a table apart from another table of the same name with a {@link
 * org.apache.gravitino.StringIdentifier} that it writes into the source when it creates the table.
 * A table that was dropped and created again directly in the source, outside Gravitino, does not
 * carry that identifier. Without this capability the server can only match such a table to a stored
 * registration by name, so the new table is loaded under the previous table's ID, creator, tags,
 * policies, privileges and owner.
 *
 * <p>A connector whose source has a stable physical identity implements this interface. The server
 * stores the identity next to the table registration and compares it when it loads a table that has
 * no Gravitino identifier. If the stored and the reported identity differ, the table is a new
 * generation: the server removes the stale registration with everything bound to it and imports the
 * table as a new one.
 *
 * <p>This is a {@link CatalogOperations} mixin, not part of the user-facing {@link TableCatalog}
 * API. It is only consulted by the server. Connectors that do not implement it keep the name-based
 * behavior.
 *
 * <p><b>Contract.</b> The returned value is an opaque, non-blank string that:
 *
 * <ul>
 *   <li>is the same for the lifetime of one physical table, including after renames, schema
 *       changes, data changes, and server restarts or failovers;
 *   <li>is different for a table that was dropped and created again under the same name. It does
 *       not have to be unique across different tables;
 *   <li>is a short value of the source's own making, never derived from table content that users
 *       can change.
 * </ul>
 *
 * <p>An implementation must not return an identity that can change while the physical table stays
 * the same (for example a creation timestamp that the source resets when it rebuilds the table for
 * an {@code ALTER TABLE}), or one that can repeat within a short time for a recreated table (for
 * example a timestamp with a coarse resolution). A false mismatch removes a live registration with
 * its tags, policies and privileges, which is worse than the behavior this capability prevents. If
 * a source cannot provide such a value for a table, the implementation returns {@code null}.
 */
@Evolving
public interface SupportsTableSourceIdentity {

  /**
   * Loads the physical identity of the given table from the underlying source.
   *
   * <p>The server calls this only after it has loaded the table, so the table is expected to exist.
   * A failure other than a missing table is propagated to the caller of the load request instead of
   * falling back to name matching, because name matching is the behavior that may hand the previous
   * table's privileges to an unrelated table.
   *
   * @param ident The identifier of the table.
   * @return The opaque physical identity of the table, or {@code null} if the source cannot report
   *     one for this table. Blank values are treated as {@code null}.
   * @throws NoSuchTableException If the table no longer exists in the source.
   * @throws NoSuchSchemaException If the schema of the table no longer exists in the source.
   */
  @Nullable
  String loadTableSourceIdentity(NameIdentifier ident)
      throws NoSuchTableException, NoSuchSchemaException;
}

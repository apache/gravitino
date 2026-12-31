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
package org.apache.gravitino.classification;

import java.security.Principal;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.tag.TagDispatcher;
import org.apache.gravitino.utils.NameIdentifierUtil;

/**
 * Manages reviewable sensitive column tag findings inferred from Spark lineage. Ensures idempotent
 * submission (replaying an event neither duplicates a finding nor undoes a rejection), restricts
 * visibility to authorized reviewers, rechecks destination field identity before acceptance, and
 * never copies grants or applies tags automatically.
 */
public class ColumnTagFindingService {

  private static final ColumnTagFindingService INSTANCE = new ColumnTagFindingService();

  private final Map<String, ColumnTagFinding> findingsById = new ConcurrentHashMap<>();
  private final Map<FindingKey, String> idByKey = new ConcurrentHashMap<>();

  /**
   * Returns the shared {@link ColumnTagFindingService} instance.
   *
   * @return The singleton service instance.
   */
  public static ColumnTagFindingService getInstance() {
    return INSTANCE;
  }

  /**
   * Submits a new finding idempotently. If a finding for the same source, destination, and
   * suggested tag already exists (including {@link FindingStatus#REJECTED} or {@link
   * FindingStatus#ACCEPTED}), the existing finding is returned unchanged.
   *
   * @param metalake Metalake name.
   * @param sourceTable Source table identifier ({@code catalog.schema.table}).
   * @param sourceColumn Source column name.
   * @param destinationTable Destination table identifier ({@code catalog.schema.table}).
   * @param destinationColumn Destination column name.
   * @param suggestedTag Suggested sensitive tag name.
   * @param runId OpenLineage run ID.
   * @param eventTime OpenLineage event time.
   * @return The persisted or existing {@link ColumnTagFinding}.
   */
  public ColumnTagFinding submitFinding(
      String metalake,
      NameIdentifier sourceTable,
      String sourceColumn,
      NameIdentifier destinationTable,
      String destinationColumn,
      String suggestedTag,
      String runId,
      Instant eventTime) {
    FindingKey key =
        new FindingKey(
            metalake,
            sourceTable.toString(),
            sourceColumn,
            destinationTable.toString(),
            destinationColumn,
            suggestedTag);

    String existingId = idByKey.get(key);
    if (existingId != null) {
      ColumnTagFinding existing = findingsById.get(existingId);
      if (existing != null) {
        return existing;
      }
    }

    String id =
        idByKey.computeIfAbsent(
            key,
            k -> {
              String newId = UUID.randomUUID().toString();
              findingsById.put(
                  newId,
                  new ColumnTagFinding(
                      newId,
                      metalake,
                      sourceTable,
                      sourceColumn,
                      destinationTable,
                      destinationColumn,
                      suggestedTag,
                      runId,
                      eventTime,
                      FindingStatus.PENDING,
                      null,
                      null));
              return newId;
            });
    return findingsById.get(id);
  }

  /**
   * Lists findings in a metalake for an authorized reviewer.
   *
   * @param metalake The metalake name.
   * @param statusFilter Optional status filter.
   * @param authorizer The Gravitino authorizer.
   * @param principal The current caller principal.
   * @return Matching findings visible to the reviewer.
   */
  public List<ColumnTagFinding> listFindings(
      String metalake,
      @Nullable FindingStatus statusFilter,
      GravitinoAuthorizer authorizer,
      Principal principal) {
    checkReviewerAccess(metalake, authorizer, principal);
    return findingsById.values().stream()
        .filter(f -> metalake.equals(f.metalake()))
        .filter(f -> statusFilter == null || f.status() == statusFilter)
        .toList();
  }

  /**
   * Accepts a finding after rechecking that the destination table and column still exist, then
   * associates only the suggested tag with the destination column (never copying grants).
   *
   * @param metalake The metalake name.
   * @param findingId The finding ID.
   * @param reviewer The reviewer principal name.
   * @param tables The table dispatcher used to recheck field identity.
   * @param tags The tag dispatcher used to associate the tag.
   * @param authorizer The Gravitino authorizer.
   * @param principal The current caller principal.
   * @return The updated {@link ColumnTagFinding}.
   */
  public ColumnTagFinding acceptFinding(
      String metalake,
      String findingId,
      String reviewer,
      TableDispatcher tables,
      TagDispatcher tags,
      GravitinoAuthorizer authorizer,
      Principal principal) {
    checkReviewerAccess(metalake, authorizer, principal);
    ColumnTagFinding finding = getFindingOrThrow(metalake, findingId);
    if (finding.status() != FindingStatus.PENDING) {
      throw new IllegalStateException("Finding " + findingId + " is already " + finding.status());
    }

    NameIdentifier fullDestTable = toFullTableIdent(metalake, finding.destinationTable());
    Table destTable = tables.loadTable(fullDestTable);
    boolean columnExists =
        destTable.columns() != null
            && Arrays.stream(destTable.columns())
                .anyMatch(c -> finding.destinationColumn().equals(c.name()));
    if (!columnExists) {
      throw new IllegalStateException(
          String.format(
              "Destination column %s.%s no longer exists; cannot accept finding %s",
              finding.destinationTable(), finding.destinationColumn(), findingId));
    }

    MetadataObject destColObj =
        MetadataObjects.of(
            List.of(
                finding.destinationTable().namespace().level(0),
                finding.destinationTable().namespace().level(1),
                finding.destinationTable().name(),
                finding.destinationColumn()),
            MetadataObject.Type.COLUMN);
    tags.associateTagsForMetadataObject(
        metalake, destColObj, new String[] {finding.suggestedTag()}, new String[0]);

    ColumnTagFinding updated = finding.withReview(FindingStatus.ACCEPTED, reviewer, Instant.now());
    findingsById.put(findingId, updated);
    return updated;
  }

  /**
   * Rejects a pending finding so future lineage replays will not recreate or accept it.
   *
   * @param metalake The metalake name.
   * @param findingId The finding ID.
   * @param reviewer The reviewer principal name.
   * @param authorizer The Gravitino authorizer.
   * @param principal The current caller principal.
   * @return The updated {@link ColumnTagFinding}.
   */
  public ColumnTagFinding rejectFinding(
      String metalake,
      String findingId,
      String reviewer,
      GravitinoAuthorizer authorizer,
      Principal principal) {
    checkReviewerAccess(metalake, authorizer, principal);
    ColumnTagFinding finding = getFindingOrThrow(metalake, findingId);
    if (finding.status() != FindingStatus.PENDING) {
      throw new IllegalStateException("Finding " + findingId + " is already " + finding.status());
    }
    ColumnTagFinding updated = finding.withReview(FindingStatus.REJECTED, reviewer, Instant.now());
    findingsById.put(findingId, updated);
    return updated;
  }

  private ColumnTagFinding getFindingOrThrow(String metalake, String findingId) {
    ColumnTagFinding finding = findingsById.get(findingId);
    if (finding == null || !metalake.equals(finding.metalake())) {
      throw new NoSuchEntityException("Column tag finding %s does not exist", findingId);
    }
    return finding;
  }

  private static void checkReviewerAccess(
      String metalake, GravitinoAuthorizer authorizer, Principal principal) {
    MetadataObject metalakeObj =
        MetadataObjects.of(List.of(metalake), MetadataObject.Type.METALAKE);
    AuthorizationRequestContext ctx = new AuthorizationRequestContext();
    boolean allowed =
        authorizer.isOwner(principal, metalake, metalakeObj, ctx)
            || authorizer.authorize(principal, metalake, metalakeObj, Privilege.Name.APPLY_TAG, ctx)
            || authorizer.authorize(principal, metalake, metalakeObj, Privilege.Name.VIEW_TAG, ctx);
    if (!allowed) {
      throw new ForbiddenException(
          "User %s is not authorized to review column tag findings in metalake %s",
          principal.getName(), metalake);
    }
  }

  private static NameIdentifier toFullTableIdent(String metalake, NameIdentifier tableIdent) {
    if (tableIdent.namespace().length() == 3) {
      return tableIdent;
    }
    return NameIdentifierUtil.ofTable(
        metalake,
        tableIdent.namespace().level(0),
        tableIdent.namespace().level(1),
        tableIdent.name());
  }

  private static final class FindingKey {
    private final String metalake;
    private final String sourceTable;
    private final String sourceColumn;
    private final String destinationTable;
    private final String destinationColumn;
    private final String suggestedTag;

    private FindingKey(
        String metalake,
        String sourceTable,
        String sourceColumn,
        String destinationTable,
        String destinationColumn,
        String suggestedTag) {
      this.metalake = metalake;
      this.sourceTable = sourceTable;
      this.sourceColumn = sourceColumn;
      this.destinationTable = destinationTable;
      this.destinationColumn = destinationColumn;
      this.suggestedTag = suggestedTag;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof FindingKey)) {
        return false;
      }
      FindingKey that = (FindingKey) o;
      return Objects.equals(metalake, that.metalake)
          && Objects.equals(sourceTable, that.sourceTable)
          && Objects.equals(sourceColumn, that.sourceColumn)
          && Objects.equals(destinationTable, that.destinationTable)
          && Objects.equals(destinationColumn, that.destinationColumn)
          && Objects.equals(suggestedTag, that.suggestedTag);
    }

    @Override
    public int hashCode() {
      return Objects.hash(
          metalake, sourceTable, sourceColumn, destinationTable, destinationColumn, suggestedTag);
    }
  }
}

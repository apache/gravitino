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

package org.apache.gravitino.storage.relational.mapper;

import java.util.List;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import org.apache.ibatis.annotations.DeleteProvider;
import org.apache.ibatis.annotations.InsertProvider;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.SelectProvider;
import org.apache.ibatis.annotations.UpdateProvider;

/** Immutable glossary definition snapshots and the pointers protected by the term write lock. */
public interface GlossaryTermRevisionMapper {
  /**
   * Current pointers for a stable identity, including a name reservation before first publication.
   */
  @Getter
  @Setter
  class Head {
    private long termId;
    private Long publishedRevision;
    private Long candidateRevision;
    private long lastRevision;
    private String reservedName;
  }

  /** A frozen definition and its decision state. */
  @Getter
  @Setter
  class Revision {
    private long revisionId;
    private long baseMetaVersion;
    private String lifecycle;
    private String snapshot;
  }

  /** Reads pointers scoped by both identity and metalake. */
  @Nullable
  @SelectProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "getRevisionHeadByMetalakeAndTermId")
  Head getRevisionHeadByMetalakeAndTermId(
      @Param("metalakeId") long metalakeId, @Param("termId") long termId);

  /** Finds the identity reserved by an unpublished create. */
  @Nullable
  @SelectProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "findTermIdByReservedName")
  Long findTermIdByReservedName(
      @Param("metalakeId") long metalakeId, @Param("normalizedName") String normalizedName);

  /** Initializes pointers in the caller's transaction. */
  @InsertProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "insertRevisionHead")
  void insertRevisionHead(
      @Param("metalakeId") long metalakeId,
      @Param("termId") long termId,
      @Param("normalizedName") @Nullable String normalizedName);

  /** Advances the pointers after the snapshot or decision is persisted. */
  @UpdateProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "updateRevisionHead")
  void updateRevisionHead(Head head);

  /** Appends the proposed or published definition. */
  @InsertProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "insertTermRevision")
  void insertTermRevision(@Param("termId") long termId, @Param("revision") Revision revision);

  /** Reads one exact revision. */
  @Nullable
  @SelectProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "getRevisionByTermIdAndRevisionId")
  Revision getRevisionByTermIdAndRevisionId(
      @Param("termId") long termId, @Param("revisionId") long revisionId);

  /** Lists snapshots and their publication states, newest first. */
  @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
  @SelectProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "listRevisionsByTermId")
  List<Revision> listRevisionsByTermId(
      @Param("termId") long termId,
      @Param("maxRevisionId") long maxRevisionId,
      @Param("limit") int limit);

  /** Lists business revision IDs, newest first. */
  @SelectProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "listRevisionIdsByTermId")
  List<Long> listRevisionIdsByTermId(
      @Param("termId") long termId,
      @Param("maxRevisionId") long maxRevisionId,
      @Param("limit") int limit);

  /** Records the effective domain of a legacy candidate before retiring its open state. */
  @UpdateProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "freezeLegacySnapshot")
  void freezeLegacySnapshot(
      @Param("termId") long termId,
      @Param("revisionId") long revisionId,
      @Param("snapshot") String snapshot);

  /** Records the decision and, when supplied, the snapshot with its materialized live version. */
  @UpdateProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "updateRevisionLifecycle")
  void updateRevisionLifecycle(
      @Param("termId") long termId,
      @Param("revisionId") long revisionId,
      @Param("state") String state,
      @Param("publishedSnapshot") @Nullable String publishedSnapshot);

  /** Removes one collected identity's snapshots. */
  @DeleteProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "deleteRevisionsByTermId")
  void deleteRevisionsByTermId(long termId);

  /** Removes the pointers for a collected identity. */
  @DeleteProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "deleteRevisionHeadByTermId")
  void deleteRevisionHeadByTermId(long termId);

  /**
   * Removes snapshots including those belonging to unpublished identities during metalake deletion.
   */
  @DeleteProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "deleteRevisionsByMetalakeId")
  void deleteRevisionsByMetalakeId(long metalakeId);

  /** Releases all pointers and candidate name reservations during metalake deletion. */
  @DeleteProvider(
      type = GlossaryTermRevisionSQLProviderFactory.class,
      method = "deleteRevisionHeadsByMetalakeId")
  void deleteRevisionHeadsByMetalakeId(long metalakeId);
}

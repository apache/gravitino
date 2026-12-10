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

package org.apache.gravitino.storage.relational.mapper.provider.base;

/** Glossary term revision SQL shared by MySQL, H2 and PostgreSQL. */
public class GlossaryTermRevisionBaseSQLProvider {
  /** Reads pointers scoped by both identity and metalake. */
  public String getRevisionHeadByMetalakeAndTermId() {
    return """
          SELECT term_id AS termId,
                 published_revision AS publishedRevision,
                 candidate_revision AS candidateRevision,
                 last_revision AS lastRevision,
                 reserved_name AS reservedName
          FROM glossary_term_revision_head
          WHERE metalake_id = #{metalakeId}
            AND term_id = #{termId}
          """;
  }

  /** Finds the identity reserved by an unpublished create. */
  public String findTermIdByReservedName() {
    return """
          SELECT term_id
          FROM glossary_term_revision_head
          WHERE metalake_id = #{metalakeId}
            AND reserved_name = #{normalizedName}
          """;
  }

  /** Initializes pointers in the caller's transaction. */
  public String insertRevisionHead() {
    return """
          INSERT INTO glossary_term_revision_head(term_id, metalake_id, last_revision, reserved_name)
          VALUES (#{termId}, #{metalakeId}, 0, #{normalizedName})
          """;
  }

  /** Advances the pointers after the snapshot or decision is persisted. */
  public String updateRevisionHead() {
    return """
          UPDATE glossary_term_revision_head
          SET last_revision = #{lastRevision},
              published_revision = #{publishedRevision},
              candidate_revision = #{candidateRevision},
              reserved_name = #{reservedName}
          WHERE term_id = #{termId}
          """;
  }

  /** Appends the proposed or published definition. */
  public String insertTermRevision() {
    return """
          INSERT INTO glossary_term_revision_info(term_id, revision_id, base_meta_version, lifecycle, snapshot)
          VALUES (#{termId}, #{revision.revisionId}, #{revision.baseMetaVersion}, #{revision.lifecycle}, #{revision.snapshot})
          """;
  }

  /** Reads one exact revision. */
  public String getRevisionByTermIdAndRevisionId() {
    return """
          SELECT revision_id AS revisionId, base_meta_version AS baseMetaVersion, lifecycle, snapshot
          FROM glossary_term_revision_info
          WHERE term_id = #{termId}
            AND revision_id = #{revisionId}
          """;
  }

  /** Lists snapshots and their publication states, newest first. */
  public String listRevisionsByTermId() {
    return """
          SELECT revision_id AS revisionId, base_meta_version AS baseMetaVersion, lifecycle, snapshot
          FROM glossary_term_revision_info
          WHERE term_id = #{termId}
            AND revision_id <= #{maxRevisionId}
          ORDER BY revision_id DESC LIMIT #{limit}
          """;
  }

  /** Lists business revision IDs, newest first. */
  public String listRevisionIdsByTermId() {
    return """
          SELECT revision_id
          FROM glossary_term_revision_info
          WHERE term_id = #{termId}
            AND revision_id <= #{maxRevisionId}
          ORDER BY revision_id DESC LIMIT #{limit}
          """;
  }

  /** Records the effective domain of a legacy candidate before retiring its open state. */
  public String freezeLegacySnapshot() {
    return """
          UPDATE glossary_term_revision_info
          SET snapshot = #{snapshot}
          WHERE term_id = #{termId}
            AND revision_id = #{revisionId}
          """;
  }

  /** Records the decision and, when supplied, the snapshot with its materialized live version. */
  public String updateRevisionLifecycle() {
    return """
          <script>
          UPDATE glossary_term_revision_info
          SET lifecycle = #{state}
          <if test="publishedSnapshot != null">, snapshot = #{publishedSnapshot}</if>
          WHERE term_id = #{termId}
            AND revision_id = #{revisionId}
          </script>
          """;
  }

  /** Removes one collected identity's snapshots. */
  public String deleteRevisionsByTermId() {
    return "DELETE FROM glossary_term_revision_info WHERE term_id = #{termId}";
  }

  /** Removes the pointers for a collected identity. */
  public String deleteRevisionHeadByTermId() {
    return "DELETE FROM glossary_term_revision_head WHERE term_id = #{termId}";
  }

  /**
   * Removes snapshots including those belonging to unpublished identities during metalake deletion.
   */
  public String deleteRevisionsByMetalakeId() {
    return """
          DELETE FROM glossary_term_revision_info
          WHERE term_id IN (
              SELECT term_id FROM glossary_term_revision_head WHERE metalake_id = #{metalakeId}
          )
          """;
  }

  /** Releases all pointers and candidate name reservations during metalake deletion. */
  public String deleteRevisionHeadsByMetalakeId() {
    return "DELETE FROM glossary_term_revision_head WHERE metalake_id = #{metalakeId}";
  }
}

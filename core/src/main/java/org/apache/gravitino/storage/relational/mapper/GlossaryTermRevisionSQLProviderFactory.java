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

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.gravitino.storage.relational.JDBCBackend.JDBCBackendType;
import org.apache.gravitino.storage.relational.mapper.provider.base.GlossaryTermRevisionBaseSQLProvider;
import org.apache.gravitino.storage.relational.mapper.provider.h2.H2SubqueryStatements;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;

/** Selects glossary term revision statements for the configured database. */
public class GlossaryTermRevisionSQLProviderFactory {
  private static final GlossaryTermRevisionBaseSQLProvider BASE =
      new GlossaryTermRevisionBaseSQLProvider();
  private static final Map<JDBCBackendType, GlossaryTermRevisionBaseSQLProvider> PROVIDERS =
      ImmutableMap.of(
          JDBCBackendType.MYSQL,
          BASE,
          JDBCBackendType.H2,
          new GlossaryTermRevisionH2Provider(),
          JDBCBackendType.POSTGRESQL,
          BASE);

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#getRevisionHeadByMetalakeAndTermId}. */
  public static String getRevisionHeadByMetalakeAndTermId() {
    return getProvider().getRevisionHeadByMetalakeAndTermId();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#findTermIdByReservedName}. */
  public static String findTermIdByReservedName() {
    return getProvider().findTermIdByReservedName();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#insertRevisionHead}. */
  public static String insertRevisionHead() {
    return getProvider().insertRevisionHead();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#updateRevisionHead}. */
  public static String updateRevisionHead() {
    return getProvider().updateRevisionHead();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#insertTermRevision}. */
  public static String insertTermRevision() {
    return getProvider().insertTermRevision();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#getRevisionByTermIdAndRevisionId}. */
  public static String getRevisionByTermIdAndRevisionId() {
    return getProvider().getRevisionByTermIdAndRevisionId();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#listRevisionsByTermId}. */
  public static String listRevisionsByTermId() {
    return getProvider().listRevisionsByTermId();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#listRevisionIdsByTermId}. */
  public static String listRevisionIdsByTermId() {
    return getProvider().listRevisionIdsByTermId();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#freezeLegacySnapshot}. */
  public static String freezeLegacySnapshot() {
    return getProvider().freezeLegacySnapshot();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#updateRevisionLifecycle}. */
  public static String updateRevisionLifecycle() {
    return getProvider().updateRevisionLifecycle();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#deleteRevisionsByTermId}. */
  public static String deleteRevisionsByTermId() {
    return getProvider().deleteRevisionsByTermId();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#deleteRevisionHeadByTermId}. */
  public static String deleteRevisionHeadByTermId() {
    return getProvider().deleteRevisionHeadByTermId();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#deleteRevisionsByMetalakeId}. */
  public static String deleteRevisionsByMetalakeId() {
    return getProvider().deleteRevisionsByMetalakeId();
  }

  /** Delegates {@link GlossaryTermRevisionBaseSQLProvider#deleteRevisionHeadsByMetalakeId}. */
  public static String deleteRevisionHeadsByMetalakeId() {
    return getProvider().deleteRevisionHeadsByMetalakeId();
  }

  private static GlossaryTermRevisionBaseSQLProvider getProvider() {
    String databaseId =
        SqlSessionFactoryHelper.getInstance()
            .getSqlSessionFactory()
            .getConfiguration()
            .getDatabaseId();
    return PROVIDERS.get(JDBCBackendType.fromString(databaseId));
  }

  static class GlossaryTermRevisionH2Provider extends GlossaryTermRevisionBaseSQLProvider {
    @Override
    public String deleteRevisionsByMetalakeId() {
      return H2SubqueryStatements.merge(
          "glossary_term_revision_info",
          "term_id",
          "SELECT term_id FROM glossary_term_revision_head WHERE metalake_id = #{metalakeId}",
          "",
          "DELETE");
    }
  }
}

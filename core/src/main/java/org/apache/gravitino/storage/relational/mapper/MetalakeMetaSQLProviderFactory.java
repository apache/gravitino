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
import java.util.List;
import java.util.Map;
import org.apache.gravitino.storage.relational.JDBCBackend.JDBCBackendType;
import org.apache.gravitino.storage.relational.mapper.provider.base.MetalakeMetaBaseSQLProvider;
import org.apache.gravitino.storage.relational.mapper.provider.postgresql.MetalakeMetaPostgreSQLProvider;
import org.apache.gravitino.storage.relational.po.MetalakePO;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.ibatis.annotations.Param;

/** SQL Provider for Metalake Meta operations. */
public class MetalakeMetaSQLProviderFactory {
  private static final Map<JDBCBackendType, MetalakeMetaBaseSQLProvider>
      METALAKE_META_SQL_PROVIDER_MAP =
          ImmutableMap.of(
              JDBCBackendType.MYSQL, new MetalakeMetaMySQLProvider(),
              JDBCBackendType.H2, new MetalakeMetaH2Provider(),
              JDBCBackendType.POSTGRESQL, new MetalakeMetaPostgreSQLProvider());

  public static MetalakeMetaBaseSQLProvider getProvider() {
    String databaseId =
        SqlSessionFactoryHelper.getInstance()
            .getSqlSessionFactory()
            .getConfiguration()
            .getDatabaseId();

    JDBCBackendType jdbcBackendType = JDBCBackendType.fromString(databaseId);
    return METALAKE_META_SQL_PROVIDER_MAP.get(jdbcBackendType);
  }

  static class MetalakeMetaMySQLProvider extends MetalakeMetaBaseSQLProvider {}

  static class MetalakeMetaH2Provider extends MetalakeMetaBaseSQLProvider {
    @Override
    public String selectMetalakeMetaByIdForShare(Long metalakeId) {
      // H2 has no shared row-lock syntax, so H2 backends fall back to an exclusive lock. Catalog
      // creations under one metalake therefore serialize on H2, and a slow creation can make a
      // concurrent one hit H2's lock timeout instead of a clean conflict.
      return selectMetalakeMetaByIdForUpdate(metalakeId);
    }

    @Override
    public String selectFirstMetalakeMetaForShare() {
      return listMetalakePOs() + " ORDER BY metalake_id ASC LIMIT 1 FOR UPDATE";
    }
  }

  public String listMetalakePOs() {
    return getProvider().listMetalakePOs();
  }

  /** Returns SQL that lists and locks all active metalakes in ascending ID order. */
  public static String listMetalakePOsForUpdate() {
    return getProvider().listMetalakePOsForUpdate();
  }

  /** Returns SQL that locks the lowest-ID active metalake for shared access. */
  public static String selectFirstMetalakeMetaForShare() {
    return getProvider().selectFirstMetalakeMetaForShare();
  }

  public static String selectMetalakeMetaByName(@Param("metalakeName") String metalakeName) {
    return getProvider().selectMetalakeMetaByName(metalakeName);
  }

  public static String selectMetalakeMetaById(@Param("metalakeId") Long metalakeId) {
    return getProvider().selectMetalakeMetaById(metalakeId);
  }

  /** Returns SQL that selects and locks an active metalake by ID. */
  public static String selectMetalakeMetaByIdForUpdate(@Param("metalakeId") Long metalakeId) {
    return getProvider().selectMetalakeMetaByIdForUpdate(metalakeId);
  }

  /** Builds SQL that returns an active metalake by ID and locks it for shared access. */
  public static String selectMetalakeMetaByIdForShare(@Param("metalakeId") Long metalakeId) {
    return getProvider().selectMetalakeMetaByIdForShare(metalakeId);
  }

  public static String selectMetalakeIdMetaByName(@Param("metalakeName") String metalakeName) {
    return getProvider().selectMetalakeIdMetaByName(metalakeName);
  }

  public static String listMetalakePOsByMetalakeIds(@Param("metalakeIds") List<Long> metalakeIds) {
    return getProvider().listMetalakePOsByMetalakeIds(metalakeIds);
  }

  public static String insertMetalakeMeta(@Param("metalakeMeta") MetalakePO metalakePO) {
    return getProvider().insertMetalakeMeta(metalakePO);
  }

  public static String insertMetalakeMetaOnDuplicateKeyUpdate(
      @Param("metalakeMeta") MetalakePO metalakePO) {
    return getProvider().insertMetalakeMetaOnDuplicateKeyUpdate(metalakePO);
  }

  public static String updateMetalakeMeta(
      @Param("newMetalakeMeta") MetalakePO newMetalakePO,
      @Param("oldMetalakeMeta") MetalakePO oldMetalakePO) {
    return getProvider().updateMetalakeMeta(newMetalakePO, oldMetalakePO);
  }

  public static String softDeleteMetalakeMetaByMetalakeId(
      @Param("metalakeId") Long metalakeId, @Param("currentVersion") Long currentVersion) {
    return getProvider().softDeleteMetalakeMetaByMetalakeId(metalakeId, currentVersion);
  }

  public static String deleteMetalakeMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit) {
    return getProvider().deleteMetalakeMetasByLegacyTimeline(legacyTimeline, limit);
  }

  public static String batchSelectMetalakeByName(
      @Param("metalakeNames") List<String> metalakeNames) {
    return getProvider().batchSelectMetalakeByName(metalakeNames);
  }
}

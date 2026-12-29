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
import org.apache.gravitino.storage.relational.po.MetalakePO;
import org.apache.ibatis.annotations.DeleteProvider;
import org.apache.ibatis.annotations.InsertProvider;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.SelectProvider;
import org.apache.ibatis.annotations.UpdateProvider;

/**
 * A MyBatis Mapper for metalake meta operation SQLs.
 *
 * <p>This interface class is a specification defined by MyBatis. It requires this interface class
 * to identify the corresponding SQLs for execution. We can write SQLs in an additional XML file, or
 * write SQLs with annotations in this interface Mapper. See: <a
 * href="https://mybatis.org/mybatis-3/getting-started.html"></a>
 */
public interface MetalakeMetaMapper {
  String TABLE_NAME = "metalake_meta";

  @SelectProvider(type = MetalakeMetaSQLProviderFactory.class, method = "listMetalakePOs")
  List<MetalakePO> listMetalakePOs();

  /** Lists and locks all active metalakes in ascending ID order for the current transaction. */
  @SelectProvider(type = MetalakeMetaSQLProviderFactory.class, method = "listMetalakePOsForUpdate")
  List<MetalakePO> listMetalakePOsForUpdate();

  /**
   * Locks the lowest-ID active metalake for shared access to fence concurrent metalake creation
   * against cross-metalake catalog cleanup.
   */
  @SelectProvider(
      type = MetalakeMetaSQLProviderFactory.class,
      method = "selectFirstMetalakeMetaForShare")
  MetalakePO selectFirstMetalakeMetaForShare();

  @SelectProvider(type = MetalakeMetaSQLProviderFactory.class, method = "selectMetalakeMetaByName")
  MetalakePO selectMetalakeMetaByName(@Param("metalakeName") String name);

  @SelectProvider(type = MetalakeMetaSQLProviderFactory.class, method = "selectMetalakeMetaById")
  MetalakePO selectMetalakeMetaById(@Param("metalakeId") Long metalakeId);

  /** Selects and locks an active metalake by ID for the current transaction. */
  @SelectProvider(
      type = MetalakeMetaSQLProviderFactory.class,
      method = "selectMetalakeMetaByIdForUpdate")
  MetalakePO selectMetalakeMetaByIdForUpdate(@Param("metalakeId") Long metalakeId);

  /** Returns an active metalake by ID and locks it for shared access. */
  @SelectProvider(
      type = MetalakeMetaSQLProviderFactory.class,
      method = "selectMetalakeMetaByIdForShare")
  MetalakePO selectMetalakeMetaByIdForShare(@Param("metalakeId") Long metalakeId);

  @SelectProvider(
      type = MetalakeMetaSQLProviderFactory.class,
      method = "listMetalakePOsByMetalakeIds")
  List<MetalakePO> listMetalakePOsByMetalakeIds(@Param("metalakeIds") List<Long> metalakeIds);

  @SelectProvider(
      type = MetalakeMetaSQLProviderFactory.class,
      method = "selectMetalakeIdMetaByName")
  Long selectMetalakeIdMetaByName(@Param("metalakeName") String name);

  @InsertProvider(type = MetalakeMetaSQLProviderFactory.class, method = "insertMetalakeMeta")
  void insertMetalakeMeta(@Param("metalakeMeta") MetalakePO metalakePO);

  @InsertProvider(
      type = MetalakeMetaSQLProviderFactory.class,
      method = "insertMetalakeMetaOnDuplicateKeyUpdate")
  void insertMetalakeMetaOnDuplicateKeyUpdate(@Param("metalakeMeta") MetalakePO metalakePO);

  /**
   * Updates an active metalake only when its OCC version still matches the observed version.
   *
   * @return the number of updated rows
   */
  @UpdateProvider(type = MetalakeMetaSQLProviderFactory.class, method = "updateMetalakeMeta")
  Integer updateMetalakeMeta(
      @Param("newMetalakeMeta") MetalakePO newMetalakePO,
      @Param("oldMetalakeMeta") MetalakePO oldMetalakePO);

  /**
   * Soft-deletes an active metalake only when its OCC version still matches.
   *
   * @return the number of deleted rows
   */
  @UpdateProvider(
      type = MetalakeMetaSQLProviderFactory.class,
      method = "softDeleteMetalakeMetaByMetalakeId")
  Integer softDeleteMetalakeMetaByMetalakeId(
      @Param("metalakeId") Long metalakeId, @Param("currentVersion") Long currentVersion);

  @DeleteProvider(
      type = MetalakeMetaSQLProviderFactory.class,
      method = "deleteMetalakeMetasByLegacyTimeline")
  Integer deleteMetalakeMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit);

  @SelectProvider(type = MetalakeMetaSQLProviderFactory.class, method = "batchSelectMetalakeByName")
  List<MetalakePO> batchSelectMetalakeByName(@Param("metalakeNames") List<String> metalakeNames);
}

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
package org.apache.gravitino.spark.connector.catalog

import java.util.{Map => JMap, Set => JSet}
import java.util.function.Supplier

import scala.collection.mutable

import org.apache.gravitino.Catalog
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.CatalogPlugin
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/** Installs session-scoped catalog discovery and cache reconciliation for Spark. */
object GravitinoCatalogVisibility {
  /**
   * Enables runtime visibility for a session. Call once after creating each Spark session, before
   * sharing it with other threads. Native Spark catalogs keep their normal behavior.
   *
   * Spark has no public hook for filtering both SQL and Catalog API discovery. This adapter
   * replaces only the session's catalog cache; unsupported cache layouts fail explicitly.
   *
   * @param session session whose managed catalogs should follow Gravitino state
   */
  def enable(session: SparkSession): Unit = {
    val managedNames = SparkCatalogCacheAccess.managedNames(session)
    if (!managedNames.isEmpty) {
      enable(session, managedNames, () => SparkCatalogCacheAccess.listEnabledCatalogs(session, managedNames))
    }
  }

  private[catalog] def enable(
      session: SparkSession,
      managedNames: JSet[String],
      visibleCatalogs: Supplier[JMap[String, Catalog]]): Unit = {
    SparkCatalogCacheAccess.install(session, existing => {
      existing match {
        case cache: VisibilityCache => cache
        case catalogs: mutable.HashMap[_, _] =>
          val cache = new VisibilityCache(session, managedNames, visibleCatalogs)
          cache ++= catalogs.asInstanceOf[mutable.HashMap[String, CatalogPlugin]]
          cache
        case _ => throw new IllegalStateException("Unsupported Spark catalog cache layout")
      }
    })
  }

  private class VisibilityCache(
      session: SparkSession,
      managedNames: JSet[String],
      visibleCatalogs: Supplier[JMap[String, Catalog]])
      extends mutable.HashMap[String, CatalogPlugin] {

    override def keys: Iterable[String] = {
      val visible = refresh()
      (super.keysIterator.toList ++ visible).distinct
    }

    override def getOrElseUpdate(name: String, initialize: => CatalogPlugin): CatalogPlugin = {
      if (managedNames.contains(name) && !refresh().contains(name)) {
        if (SparkCatalogCacheAccess.isCurrentCatalog(session, name)) {
          // Spark's optimizer reads the current namespace even for SHOW CATALOGS. Retain the
          // selection without retaining a query-capable connector or changing the query target.
          return new UnavailableCatalog(name)
        }
        throw new IllegalStateException("Catalog is disabled or not visible: " + name)
      }
      super.getOrElseUpdate(name, initialize)
    }

    private def refresh(): Set[String] = {
      // Finish the remote read before changing the cache: transient failures must not evict it.
      val names = visibleCatalogs.get().keySet().iterator()
      val visible = mutable.Set.empty[String]
      while (names.hasNext) {
        val name = names.next()
        if (managedNames.contains(name)) {
          visible += name
        }
      }
      val managed = managedNames.iterator()
      while (managed.hasNext) {
        val name = managed.next()
        if (!visible.contains(name)) {
          super.remove(name)
        }
      }
      visible.toSet
    }
  }

  private class UnavailableCatalog(override val name: String) extends CatalogPlugin {
    override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = ()
  }
}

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
package org.apache.gravitino.spark.connector.catalog;

import java.lang.reflect.Field;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.CatalogManager;
import org.apache.spark.sql.internal.SQLConf;
import scala.Option;
import scala.Tuple2;
import scala.collection.Iterator;

/** Version-specific access to Spark's initialized catalog cache. */
final class SparkCatalogCacheAccess {
  private static final String CATALOG_PREFIX = "spark.sql.catalog.";

  private SparkCatalogCacheAccess() {}

  static Set<String> managedNames(SparkSession session) {
    Set<String> names = new HashSet<>();
    SQLConf conf = session.sessionState().conf();
    Iterator<Tuple2<String, String>> configurations = conf.getAllConfs().iterator();
    while (configurations.hasNext()) {
      Tuple2<String, String> configuration = configurations.next();
      if (configuration._1().startsWith(CATALOG_PREFIX)) {
        String name = configuration._1().substring(CATALOG_PREFIX.length());
        if (!name.contains(".")) {
          // Extensions need not extend BaseCatalog. A session can override a driver's registration.
          String registrationKey = GravitinoSparkConfig.GRAVITINO_REGISTERED_CATALOG_PREFIX + name;
          if (configuration._2().equals(conf.getConfString(registrationKey, ""))) {
            names.add(name);
            continue;
          }
          try {
            Class<?> catalogClass =
                Class.forName(
                    configuration._2(), false, Thread.currentThread().getContextClassLoader());
            if (BaseCatalog.class.isAssignableFrom(catalogClass)) {
              names.add(name);
            }
          } catch (ClassNotFoundException | LinkageError e) {
            // An unavailable native provider must not prevent discovery of unrelated catalogs.
          }
        }
      }
    }
    return names;
  }

  static Map<String, Catalog> listEnabledCatalogs(SparkSession session, Set<String> managedNames) {
    // Catalog API discovery can run while another session is active on the calling thread.
    return session.withActive(
        () -> GravitinoCatalogManager.get().listEnabledCatalogs(managedNames));
  }

  static boolean isCurrentCatalog(SparkSession session, String name) {
    CatalogManager manager = session.sessionState().catalogManager();
    try {
      Field field = CatalogManager.class.getDeclaredField("_currentCatalogName");
      field.setAccessible(true);
      @SuppressWarnings("unchecked")
      Option<String> current = (Option<String>) field.get(manager);
      return name.equals(
          current.isDefined()
              ? current.get()
              : session.sessionState().conf().getConf(SQLConf.DEFAULT_CATALOG()));
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("Unsupported Spark current catalog layout", e);
    }
  }

  static void install(SparkSession session, UnaryOperator<Object> replacement) {
    CatalogManager manager = session.sessionState().catalogManager();
    synchronized (manager) {
      try {
        Field field = CatalogManager.class.getDeclaredField("catalogs");
        field.setAccessible(true);
        field.set(manager, replacement.apply(field.get(manager)));
      } catch (ReflectiveOperationException e) {
        throw new IllegalStateException("Unsupported Spark catalog cache layout", e);
      }
    }
  }
}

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

package org.apache.gravitino.spark.connector.plugin;

import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import org.apache.gravitino.spark.connector.catalog.SparkCatalogKind;
import org.apache.gravitino.spark.connector.paimon.GravitinoPaimonCatalogSpark40;
import org.apache.spark.api.plugin.DriverPlugin;
import org.apache.spark.api.plugin.SparkPlugin;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Tests that this module's bindings are complete. Constructing the driver plugin runs {@code
 * SparkBindings.build()}, whose Preconditions reject a missing binding, so a catalog this module
 * forgot to bind fails here rather than at session startup.
 */
public class TestGravitinoSparkPlugin {

  @Test
  void testTheBindingsThisModuleDeclaresAreComplete() {
    Assertions.assertNotNull(new GravitinoSparkPlugin().driverPlugin());
  }

  @Test
  void testPaimonCatalogBinding() {
    GravitinoDriverPlugin driver =
        (GravitinoDriverPlugin) new GravitinoSparkPlugin().driverPlugin();
    Assertions.assertEquals(
        GravitinoPaimonCatalogSpark40.class.getName(),
        driver.catalogClassName(SparkCatalogKind.LAKEHOUSE_PAIMON));
  }

  @Test
  void testDriverPluginStartsWithoutPaimon() throws Exception {
    URL classes = GravitinoSparkPlugin.class.getProtectionDomain().getCodeSource().getLocation();
    try (URLClassLoader loader =
        new URLClassLoader(new URL[] {classes}, GravitinoSparkPlugin.class.getClassLoader()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith("org.apache.paimon.")) {
              throw new ClassNotFoundException(name);
            }
            if (name.startsWith("org.apache.gravitino.spark.connector.")) {
              synchronized (getClassLoadingLock(name)) {
                Class<?> loaded = findLoadedClass(name);
                if (loaded == null) {
                  loaded = findClass(name);
                }
                if (resolve) {
                  resolveClass(loaded);
                }
                return loaded;
              }
            }
            return super.loadClass(name, resolve);
          }
        }) {
      Assertions.assertThrows(
          NoClassDefFoundError.class,
          () -> loader.loadClass(GravitinoPaimonCatalogSpark40.class.getName()));
      SparkPlugin plugin =
          (SparkPlugin)
              loader.loadClass(GravitinoSparkPlugin.class.getName()).getConstructor().newInstance();
      Class<?> kind = loader.loadClass(SparkCatalogKind.class.getName());
      DriverPlugin driver = plugin.driverPlugin();
      Method lookup = driver.getClass().getDeclaredMethod("catalogClassName", kind);
      lookup.setAccessible(true);
      Assertions.assertNull(lookup.invoke(driver, kind.getField("LAKEHOUSE_PAIMON").get(null)));
    }
  }
}

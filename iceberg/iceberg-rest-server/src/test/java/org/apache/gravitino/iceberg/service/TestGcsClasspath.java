/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gravitino.iceberg.service;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.google.api.client.util.DateTime;
import java.net.URL;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

class TestGcsClasspath {
  @Test
  void testStorageObjectLinksAgainstIcebergGcsSdk() throws Exception {
    // The Storage API is supplied by iceberg-gcp-bundle at runtime.
    Class<?> storageObjectClass =
        Class.forName("com.google.api.services.storage.model.StorageObject");
    String classResource = storageObjectClass.getName().replace('.', '/') + ".class";
    List<URL> copies =
        Collections.list(storageObjectClass.getClassLoader().getResources(classResource));
    assertEquals(1, copies.size(), () -> "StorageObject classpath entries: " + copies);

    DateTime customTime = new DateTime(0L);
    Object storageObject = storageObjectClass.getConstructor().newInstance();
    storageObjectClass.getMethod("setCustomTime", DateTime.class).invoke(storageObject, customTime);
    assertEquals(customTime, storageObjectClass.getMethod("getCustomTime").invoke(storageObject));
  }
}

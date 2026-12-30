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
package org.apache.gravitino.catalog;

import java.net.URI;
import java.net.URL;
import java.nio.file.Paths;
import java.util.Collections;
import org.apache.gravitino.utils.IsolatedClassLoader;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.GlobalStorageStatistics;
import org.apache.hadoop.fs.StorageStatistics;
import org.apache.hadoop.fs.s3a.S3AFileSystem;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestS3AStatisticsIsolation {
  @Test
  void testReopenS3AWithSharedHadoop() throws Exception {
    ClassLoader original = Thread.currentThread().getContextClassLoader();
    // Only the fileset bundle supplies S3A. The server supplies Hadoop common.
    ClassLoader server =
        new ClassLoader(original) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith("org.apache.hadoop.fs.s3a.")) {
              throw new ClassNotFoundException(name);
            }
            return super.loadClass(name, resolve);
          }

          @Override
          public URL getResource(String name) {
            return name.startsWith("org/apache/hadoop/fs/s3a/") ? null : super.getResource(name);
          }
        };
    StorageStatistics previous = GlobalStorageStatistics.INSTANCE.get("S3AStorageStatistics");
    try {
      Thread.currentThread().setContextClassLoader(server);
      StorageStatistics first = openS3A();
      StorageStatistics second = openS3A();
      Assertions.assertNotSame(first.getClass(), second.getClass());
      Assertions.assertSame(previous, GlobalStorageStatistics.INSTANCE.get("S3AStorageStatistics"));
    } finally {
      Thread.currentThread().setContextClassLoader(original);
    }
  }

  @Test
  void testSharedS3AKeepsParentRegistry() throws Exception {
    try (IsolatedClassLoader loader = newCatalogLoader()) {
      Assertions.assertSame(
          GlobalStorageStatistics.class,
          loader.withClassLoader(cl -> cl.loadClass(GlobalStorageStatistics.class.getName())));
    }
  }

  private static IsolatedClassLoader newCatalogLoader() throws Exception {
    URL bundle = S3AFileSystem.class.getProtectionDomain().getCodeSource().getLocation();
    return CatalogManager.buildCatalogClassLoader(
        "fileset", Collections.singletonList(Paths.get(bundle.toURI()).getParent().toString()));
  }

  private static StorageStatistics openS3A() throws Exception {
    try (IsolatedClassLoader loader = newCatalogLoader()) {
      return loader.withClassLoader(
          cl -> {
            Configuration conf = new Configuration(false);
            conf.setClassLoader(cl);
            conf.set("fs.s3a.impl", S3AFileSystem.class.getName());
            conf.set(
                "fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider");
            conf.set("fs.s3a.endpoint", "http://127.0.0.1:1");
            conf.set("fs.s3a.endpoint.region", "us-east-1");
            conf.setInt("fs.s3a.bucket.probe", 0);
            try (FileSystem fs = FileSystem.newInstance(URI.create("s3a://test-bucket"), conf)) {
              Assertions.assertSame(cl, fs.getStorageStatistics().getClass().getClassLoader());
              return fs.getStorageStatistics();
            }
          });
    }
  }
}

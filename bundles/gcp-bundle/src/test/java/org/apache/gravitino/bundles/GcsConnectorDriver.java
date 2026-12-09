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
package org.apache.gravitino.bundles;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

/**
 * Writes, reads and lists a file with the GCS connector. It only uses the Hadoop API, so that
 * {@link TestGcpBundleConnector} can load it in a class loader that only sees the bundle jar, where
 * the Hadoop API, the GCS connector and its libraries all come from the bundle.
 */
public final class GcsConnectorDriver {

  private GcsConnectorDriver() {}

  /**
   * Runs the file operations.
   *
   * @param config the Hadoop configuration
   * @param file the file to write, for example {@code gs://bucket/dir/file.txt}
   * @param content the content to write
   * @return the file system class, the file length, the content read back and the listed paths
   * @throws IOException if a file operation fails
   */
  public static List<String> run(Map<String, String> config, String file, String content)
      throws IOException {
    Configuration conf = new Configuration(false);
    config.forEach(conf::set);
    Path path = new Path(file);
    List<String> result = new ArrayList<>();
    try (FileSystem fs = FileSystem.newInstance(URI.create(file), conf)) {
      result.add(fs.getClass().getName());
      try (FSDataOutputStream out = fs.create(path, false)) {
        out.write(content.getBytes(StandardCharsets.UTF_8));
      }
      FileStatus status = fs.getFileStatus(path);
      result.add(String.valueOf(status.getLen()));
      try (InputStream in = fs.open(path)) {
        result.add(new String(readAll(in), StandardCharsets.UTF_8));
      }
      for (FileStatus child : fs.listStatus(path.getParent())) {
        result.add(child.getPath().toString());
      }
    }
    return result;
  }

  private static byte[] readAll(InputStream in) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    byte[] buffer = new byte[4096];
    for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
      out.write(buffer, 0, n);
    }
    return out.toByteArray();
  }
}

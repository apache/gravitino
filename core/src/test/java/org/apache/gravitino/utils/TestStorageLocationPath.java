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
package org.apache.gravitino.utils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class TestStorageLocationPath {

  @ParameterizedTest
  @CsvSource({
    // Same, parent and child.
    "s3://b/a, s3://b/a",
    "s3://b/a, s3://b/a/c",
    "s3://b/a/c/d, s3://b/a",
    // Trailing and redundant slashes, dot segments.
    "s3://b/a/, s3://b/a",
    "s3://b//a//c, s3://b/a/c",
    "s3://b/a/./c, s3://b/a/c",
    "s3://b/x/../a, s3://b/a",
    // Bucket root.
    "s3://b, s3://b/a",
    "s3://b/, s3://b/a/c",
    // Scheme aliases.
    "s3://b/a, s3a://b/a",
    "s3n://b/a, s3a://b/a",
    "abfs://c@acct.dfs.core.windows.net/a, abfss://c@acct.dfs.core.windows.net/a",
    "abfss:///a, abfss://c@acct.dfs.core.windows.net/a",
    "wasb://c@acct.blob.core.windows.net/a, abfss://c@acct.dfs.core.windows.net/a",
    "file:/data, file:///data/a",
    "file://localhost/data, file:/data",
    // Case of scheme and host.
    "S3://Bucket/a, s3://bucket/a",
    "HDFS://NameNode/a, hdfs://namenode/a",
    // Default ports.
    "hdfs://nn:8020/a, hdfs://nn/a",
    "abfss://c@acct.dfs.core.windows.net:443/a, abfss://c@acct.dfs.core.windows.net/a",
    "webhdfs://nn:9870/a, webhdfs://nn/a",
    // Credentials in the authority do not change the storage.
    "s3a://key:secret@b/a, s3a://b/a",
    // A missing scheme or authority matches any.
    "/data, file:/data/a",
    "/data/a, hdfs://nn:8020/data",
    "/a, s3://b/a",
    "hdfs:///data, hdfs://nn:8020/data",
    // Relative paths are compared by their segments.
    "data/a, /data/a/b"
  })
  public void testOverlap(String left, String right) {
    Assertions.assertTrue(StorageLocationPath.of(left).overlaps(StorageLocationPath.of(right)));
    Assertions.assertTrue(StorageLocationPath.of(right).overlaps(StorageLocationPath.of(left)));
  }

  @ParameterizedTest
  @CsvSource({
    // Siblings.
    "s3://b/a, s3://b/ab",
    "s3://b/a/c, s3://b/a/d",
    "/a, /ab",
    // Different storage.
    "s3://b/a, s3://c/a",
    "s3://b/a, gs://b/a",
    "file:/a, hdfs://nn/a",
    "hdfs://nn/a, hdfs://other/a",
    "hdfs://nn:9000/a, hdfs://nn/a",
    "abfss://c@acct.dfs.core.windows.net/a, abfss://d@acct.dfs.core.windows.net/a",
    "abfss://c@acct.dfs.core.windows.net/a, abfss://c@other.dfs.core.windows.net/a",
    // Paths are case sensitive.
    "s3://b/a, s3://b/A",
    // Encoded and special characters are literal.
    "s3://b/a%20b, 's3://b/a b'",
    "s3://b/a_b, s3://b/aXb",
    // A malformed location matches only what has the same segments.
    "s3:b/a, s3://b/a"
  })
  public void testNoOverlap(String left, String right) {
    Assertions.assertFalse(StorageLocationPath.of(left).overlaps(StorageLocationPath.of(right)));
    Assertions.assertFalse(StorageLocationPath.of(right).overlaps(StorageLocationPath.of(left)));
  }

  @ParameterizedTest
  @CsvSource({"''", "' '"})
  public void testBlankLocationOverlapsNothing(String blank) {
    StorageLocationPath path = StorageLocationPath.of(blank);

    Assertions.assertFalse(path.overlaps(StorageLocationPath.of("/")));
    Assertions.assertFalse(StorageLocationPath.of("/").overlaps(path));
    Assertions.assertFalse(path.isWellFormed());
  }

  @ParameterizedTest
  @CsvSource({"s3:b/a", "data/a", "a:b"})
  public void testMalformedLocationIsParsed(String location) {
    StorageLocationPath path = StorageLocationPath.of(location);

    Assertions.assertFalse(path.isWellFormed());
    Assertions.assertTrue(path.overlaps(path));
  }
}

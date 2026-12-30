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
package org.apache.gravitino.maintenance.jobs.iceberg;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.gravitino.maintenance.jobs.BuiltInJobTemplateProvider;
import org.apache.gravitino.maintenance.optimizer.common.util.OrphanFileLocationUtils;
import org.apache.gravitino.policy.IcebergOrphanFileRemovalContent;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.junit.jupiter.api.Test;

/** Tests orphan cleanup templates, argument parsing, and location boundaries. */
public class TestIcebergRemoveOrphanFilesJob {
  /** Verifies template registration. */
  @Test
  public void testTemplateRegistration() {
    assertTrue(new IcebergRemoveOrphanFilesJob().jobTemplate().environments().isEmpty());
    assertTrue(
        new BuiltInJobTemplateProvider()
            .jobTemplates().stream()
                .anyMatch(t -> t.name().equals("builtin-iceberg-remove-orphan-files")));
    assertTrue(
        new IcebergRemoveOrphanFilesJob().jobTemplate().arguments().contains("{{dry_run:-false}}"));
  }

  /** Verifies server-side template discovery without Spark, Iceberg, or Hadoop libraries. */
  @Test
  public void testTemplateLoadsWithoutSparkRuntime() throws Exception {
    List<URL> urls = new ArrayList<>();
    for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
      File file = new File(entry);
      String name = file.getName();
      if (!name.startsWith("spark-")
          && !name.startsWith("iceberg-")
          && !name.startsWith("hadoop-")) {
        urls.add(file.toURI().toURL());
      }
    }
    try (URLClassLoader loader =
        new URLClassLoader(
            urls.toArray(new URL[0]), ClassLoader.getSystemClassLoader().getParent())) {
      assertThrows(
          ClassNotFoundException.class,
          () -> loader.loadClass("org.apache.spark.sql.SparkSession"));
      Class<?> providerClass = loader.loadClass(BuiltInJobTemplateProvider.class.getName());
      Object provider = providerClass.getDeclaredConstructor().newInstance();
      List<?> templates = (List<?>) providerClass.getMethod("jobTemplates").invoke(provider);
      List<String> names = new ArrayList<>();
      for (Object template : templates) {
        names.add((String) template.getClass().getMethod("name").invoke(template));
      }
      assertTrue(names.contains("builtin-iceberg-remove-orphan-files"));
    }
  }

  /** Verifies defaults and explicit dry run. */
  @Test
  public void testDefaultsAndExplicitDryRun() {
    assertFalse(IcebergRemoveOrphanFilesJob.parseDryRun(null));
    assertFalse(IcebergRemoveOrphanFilesJob.parseDryRun("false"));
    assertTrue(IcebergRemoveOrphanFilesJob.parseDryRun("true"));
    assertThrows(
        IllegalArgumentException.class, () -> IcebergRemoveOrphanFilesJob.parseDryRun("yes"));
  }

  /** Verifies prefix_listing remains a template argument. */
  @Test
  public void testPrefixListingTemplateArgument() {
    assertTrue(
        new IcebergRemoveOrphanFilesJob()
            .jobTemplate()
            .arguments()
            .contains("{{prefix_listing:-}}"));
  }

  /**
   * Verifies bulk FileIO deletes use {@code deleteFiles} instead of per-path {@code deleteFile}.
   */
  @Test
  public void testDeleteOrphanFilesUsesBulkApiWhenSupported() {
    RecordingBulkFileIO io = new RecordingBulkFileIO();
    IcebergRemoveOrphanFilesJob.deleteOrphanFiles(io, Arrays.asList("a", "b"));
    assertEquals(Arrays.asList("a", "b"), io.bulkDeleted);
    assertTrue(io.singleDeleted.isEmpty());
  }

  /** Verifies FileIO without bulk support still deletes each scanned path. */
  @Test
  public void testDeleteOrphanFilesFallsBackToDeleteFile() {
    RecordingFileIO io = new RecordingFileIO();
    IcebergRemoveOrphanFilesJob.deleteOrphanFiles(io, Arrays.asList("a", "b"));
    assertEquals(Arrays.asList("a", "b"), io.singleDeleted);
  }

  /** Verifies a bulk delete failure fails the job instead of reporting files as removed. */
  @Test
  public void testBulkDeleteFailurePropagates() {
    RecordingBulkFileIO io = new RecordingBulkFileIO();
    io.failBulk = true;
    assertThrows(
        BulkDeletionFailureException.class,
        () -> IcebergRemoveOrphanFilesJob.deleteOrphanFiles(io, Collections.singletonList("a")));
    assertTrue(io.singleDeleted.isEmpty());
  }

  /** Verifies explicit and FileIO-based prefix_listing resolution. */
  @Test
  public void testResolvePrefixListing() {
    FileIO plainIo = new StubFileIO();
    FileIO prefixIo = new StubPrefixFileIO();
    assertNull(IcebergRemoveOrphanFilesJob.resolvePrefixListing(null, plainIo));
    assertNull(IcebergRemoveOrphanFilesJob.resolvePrefixListing("  ", plainIo));
    assertEquals(Boolean.TRUE, IcebergRemoveOrphanFilesJob.resolvePrefixListing(null, prefixIo));
    assertEquals(Boolean.TRUE, IcebergRemoveOrphanFilesJob.resolvePrefixListing("true", plainIo));
    assertEquals(
        Boolean.FALSE, IcebergRemoveOrphanFilesJob.resolvePrefixListing("false", prefixIo));
    assertThrows(
        IllegalArgumentException.class,
        () -> IcebergRemoveOrphanFilesJob.resolvePrefixListing("yes", plainIo));
  }

  private static class StubFileIO implements FileIO {
    @Override
    public InputFile newInputFile(String path) {
      throw new UnsupportedOperationException();
    }

    @Override
    public OutputFile newOutputFile(String path) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void deleteFile(String path) {
      throw new UnsupportedOperationException();
    }
  }

  private static class RecordingFileIO extends StubFileIO {
    final List<String> singleDeleted = new ArrayList<>();

    @Override
    public void deleteFile(String path) {
      singleDeleted.add(path);
    }
  }

  private static final class RecordingBulkFileIO extends RecordingFileIO
      implements SupportsBulkOperations {
    final List<String> bulkDeleted = new ArrayList<>();
    boolean failBulk;

    @Override
    public void deleteFiles(Iterable<String> pathsToDelete) {
      if (failBulk) {
        throw new BulkDeletionFailureException(1);
      }
      for (String path : pathsToDelete) {
        bulkDeleted.add(path);
      }
    }
  }

  private static final class StubPrefixFileIO extends StubFileIO
      implements SupportsPrefixOperations {
    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
      return Collections.emptyList();
    }

    @Override
    public void deletePrefix(String prefix) {
      throw new UnsupportedOperationException();
    }
  }

  @Test
  public void testOrphanAfterMetricNames() {
    assertEquals(
        "custom-removed-file-number", IcebergOrphanFileRemovalContent.REMOVED_FILE_NUMBER_METRIC);
    assertEquals(
        "custom-removed-file-size", IcebergOrphanFileRemovalContent.REMOVED_FILE_SIZE_METRIC);
    assertEquals(
        "custom-found-file-number", IcebergOrphanFileRemovalContent.FOUND_FILE_NUMBER_METRIC);
    assertEquals("custom-found-file-size", IcebergOrphanFileRemovalContent.FOUND_FILE_SIZE_METRIC);
  }

  /** Verifies location boundaries. */
  @Test
  public void testLocationBoundaries() {
    assertDoesNotThrow(
        () ->
            OrphanFileLocationUtils.validateLocation(
                "s3://bucket/db/table", "s3://bucket/db/table/data/"));
    assertDoesNotThrow(
        () ->
            OrphanFileLocationUtils.validateLocation(
                "s3://bucket/db/table/", "s3://bucket/db/table"));
    for (String location :
        new String[] {
          "s3://bucket/db/table2",
          "s3://other/db/table",
          "s3://bucket/db",
          "s3://bucket/db/table/../other",
          "s3://bucket/db/table/%2e%2e/other",
          "s3://bucket/db/table?x=1",
          "relative/path",
          "s3a://bucket/db/table"
        }) {
      assertThrows(
          IllegalArgumentException.class,
          () -> OrphanFileLocationUtils.validateLocation("s3://bucket/db/table", location),
          location);
    }
  }
}

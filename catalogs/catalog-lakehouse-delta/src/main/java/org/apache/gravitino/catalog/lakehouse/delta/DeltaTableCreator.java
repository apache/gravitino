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
package org.apache.gravitino.catalog.lakehouse.delta;

import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.TransactionBuilder;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;

/** Writes the initial Delta commit for a managed table. */
final class DeltaTableCreator {
  private DeltaTableCreator() {}

  static Path location(@Nullable String warehouse, String schema, String table) {
    if (warehouse == null || warehouse.isBlank()) {
      throw new IllegalArgumentException(
          "Configure a warehouse URI to create managed Delta tables");
    }
    Path root = new Path(warehouse);
    if (root.toUri().getAuthority() != null && root.toUri().getPath().isEmpty()) {
      root = new Path(root, "/");
    }
    if (!root.isAbsolute() || root.toUri().getScheme() == null) {
      throw new IllegalArgumentException("Expected an absolute warehouse URI");
    }
    for (String segment : List.of(schema, table)) {
      if (!segment.matches("[\\p{L}\\p{N}_-][\\p{L}\\p{N}_.-]*")) {
        throw new IllegalArgumentException("Invalid warehouse path component: " + segment);
      }
    }
    return new Path(new Path(root, schema), table);
  }

  static Snapshot create(
      Engine engine,
      Configuration hadoop,
      Path path,
      String transactionId,
      StructType schema,
      Transform[] partitioning) {
    List<String> partitions =
        Arrays.stream(partitioning)
            .map(
                transform -> {
                  if (!(transform instanceof Transforms.IdentityTransform identity)
                      || identity.fieldName().length != 1) {
                    throw new IllegalArgumentException(
                        "Delta requires identity partitions on top-level columns");
                  }
                  return identity.fieldName()[0];
                })
            .toList();
    Table table = Table.forPath(engine, path.toString());
    try {
      SnapshotImpl existing = (SnapshotImpl) table.getLatestSnapshot(engine);
      // A server can stop after version zero is durable and before its registry insert commits.
      // Resume only our own creation, with the original definition and no intervening writes.
      if (existing.getVersion(engine) == 0
          && existing.getLatestTransactionVersion(engine, transactionId).equals(Optional.of(0L))
          && existing.getSchema(engine).equals(schema)
          && existing.getPartitionColumnNames(engine).equals(partitions)) {
        return existing;
      }
      throw new IllegalArgumentException(
          "Warehouse location already contains a Delta table: " + path);
    } catch (TableNotFoundException missing) {
      requireEmpty(hadoop, path);
    }
    TransactionBuilder builder =
        table
            .createTransactionBuilder(engine, "Gravitino", Operation.CREATE_TABLE)
            .withSchema(engine, schema)
            .withTransactionId(engine, transactionId, 0);
    if (!partitions.isEmpty()) {
      builder.withPartitionColumns(engine, partitions);
    }
    builder.build(engine).commit(engine, CloseableIterable.emptyIterable());
    return table.getSnapshotAsOfVersion(engine, 0);
  }

  private static void requireEmpty(Configuration hadoop, Path path) {
    try {
      FileSystem fs = path.getFileSystem(hadoop);
      RemoteIterator<FileStatus> entries = fs.listStatusIterator(path);
      while (entries.hasNext()) {
        FileStatus entry = entries.next();
        // Kernel may have created only the log directory before a failed first commit.
        if (entry.isDirectory()
            && entry.getPath().getName().equals("_delta_log")
            && !fs.listStatusIterator(entry.getPath()).hasNext()) {
          continue;
        }
        throw new IllegalArgumentException("Warehouse location is not empty: " + path);
      }
    } catch (FileNotFoundException missing) {
      // A fresh table normally has no directory yet.
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot inspect warehouse location " + path, e);
    }
  }
}

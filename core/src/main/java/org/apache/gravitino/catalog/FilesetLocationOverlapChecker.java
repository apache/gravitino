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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.FilesetLocation;
import org.apache.gravitino.utils.Executable;
import org.apache.gravitino.utils.StorageLocationPath;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps track of filesets of a metalake that use overlapping storage locations. A recursive delete
 * is safe only if the dropped fileset exclusively owns its path, so drops that would delete data of
 * another fileset are refused, and new overlaps can be reported or rejected.
 */
public class FilesetLocationOverlapChecker {

  private static final Logger LOG = LoggerFactory.getLogger(FilesetLocationOverlapChecker.class);

  private static final int PAGE_SIZE = 1000;

  private final EntityStore store;

  /**
   * Creates a checker.
   *
   * @param store the store that holds the filesets
   */
  public FilesetLocationOverlapChecker(EntityStore store) {
    this.store = store;
  }

  /**
   * Checks that the storage of a managed fileset can be deleted. Filesets that are dropped by the
   * same cascading drop are ignored.
   *
   * <p>If {@link #checkCascadeDrop} of the current drop already compared the fileset, only the
   * locations stored since then are read, as stored locations never change. A location whose row ID
   * was allocated before the pre-check but that was committed after the pre-check read the
   * locations is not seen. Neither is a fileset registered after this check and before the files
   * are deleted.
   *
   * @param ident the identifier of the fileset to drop
   * @param fileset the fileset to drop
   * @throws FilesetLocationInUseException if another fileset uses one of the locations
   * @throws IOException if the other filesets cannot be read
   */
  public void checkDrop(NameIdentifier ident, FilesetEntity fileset) throws IOException {
    String metalake = ident.namespace().level(0);
    Optional<NameIdentifier> scope = FilesetDropScope.enclosing(ident);
    // Dropping the whole metalake drops every fileset that could conflict.
    if (scope.isPresent() && !scope.get().hasNamespace()) {
      return;
    }

    List<StorageLocationPath> dropped =
        fileset.storageLocations().values().stream()
            .map(StorageLocationPath::of)
            .collect(Collectors.toList());
    Set<NameIdentifier> conflicts = new LinkedHashSet<>();
    Consumer<FilesetLocation> collect =
        other -> {
          boolean sameDrop =
              other.filesetId() == fileset.id()
                  || scope
                      .map(s -> FilesetDropScope.isWithin(other.filesetIdent(), s))
                      .orElse(false);
          if (!sameDrop) {
            StorageLocationPath otherPath = parse(other);
            if (dropped.stream().anyMatch(otherPath::overlaps)) {
              conflicts.add(other.filesetIdent());
            }
          }
        };

    OptionalLong checkedRowId = FilesetDropScope.checkedRowId(fileset.id());
    if (!checkedRowId.isPresent()) {
      store.listFilesetLocationsByPath(metalake, dropped).forEach(collect);
    } else if (store.getMaxFilesetLocationRowId() > checkedRowId.getAsLong()) {
      // Usually nothing was stored since the pre-check, and finding that out is one index lookup.
      forEachLocation(metalake, null, null, checkedRowId.getAsLong(), collect);
    }
    refuseIfAny(ident, conflicts);
  }

  /**
   * Checks that the storage of every managed fileset in a catalog or schema can be deleted, against
   * the filesets outside of it. Nothing is checked when the whole metalake is being dropped.
   *
   * <p>If the thread is in the {@link FilesetDropScope} of this container and the check passes, the
   * later {@link #checkDrop} of each compared fileset reads only the locations stored from now on.
   *
   * @param container the identifier of the catalog or schema to drop
   * @throws FilesetLocationInUseException if a fileset outside the drop uses one of the locations
   * @throws IOException if the filesets cannot be read
   */
  public void checkCascadeDrop(NameIdentifier container) throws IOException {
    NameIdentifier scope = FilesetDropScope.enclosing(container).orElse(container);
    if (!scope.hasNamespace()) {
      return;
    }

    String[] levels = container.namespace().levels();
    String metalake = levels[0];
    boolean isSchema = levels.length == 2;
    String catalog = isSchema ? levels[1] : container.name();
    String schema = isSchema ? container.name() : null;

    // Read before any location, so that a location the reads below miss has a greater row ID.
    long rowId = store.getMaxFilesetLocationRowId();
    PathIndex managed = new PathIndex();
    Set<Long> managedIds = new HashSet<>();
    forEachLocation(
        metalake,
        catalog,
        schema,
        0,
        location -> {
          if (location.filesetType() == Fileset.Type.MANAGED) {
            managed.add(parse(location));
            managedIds.add(location.filesetId());
          }
        });
    if (managed.isEmpty()) {
      return;
    }

    Set<NameIdentifier> conflicts = new LinkedHashSet<>();
    forEachLocation(
        metalake,
        null,
        null,
        0,
        location -> {
          if (!FilesetDropScope.isWithin(location.filesetIdent(), scope)
              && managed.overlapsAny(parse(location))) {
            conflicts.add(location.filesetIdent());
          }
        });
    refuseIfAny(container, conflicts);
    FilesetDropScope.recordPreCheck(container, rowId, managedIds);
  }

  /**
   * Logs a warning if a fileset that is about to use, or already uses, the locations overlaps
   * another fileset in a way that would let a drop delete data of the other one, see {@link
   * #checkNewLocations}. It never fails: a failed lookup is logged as well.
   *
   * @param ident the identifier of the fileset
   * @param filesetId the ID of the fileset
   * @param type the type the fileset is going to have
   * @param locations the storage locations of the fileset
   */
  public void warnIfOverlapping(
      NameIdentifier ident, long filesetId, Fileset.Type type, Collection<String> locations) {
    try {
      Set<NameIdentifier> overlaps = findOverlaps(ident, filesetId, type, locations);
      if (!overlaps.isEmpty()) {
        LOG.warn(
            "The storage locations of the {} fileset {} overlap the ones of {}. Dropping them may "
                + "be refused until the overlap is resolved",
            type,
            ident,
            overlaps);
      }
    } catch (IOException | RuntimeException e) {
      LOG.warn("Cannot check whether the storage locations of fileset {} overlap", ident, e);
    }
  }

  /**
   * Checks that a fileset may use the locations. Two filesets may not overlap if either of them is
   * MANAGED; EXTERNAL filesets may overlap each other.
   *
   * <p>Alone this does not keep concurrent writers from registering overlapping filesets, see
   * {@link EntityStore#executeWithMetalakeLock}.
   *
   * @param ident the identifier of the fileset
   * @param filesetId the ID of the fileset
   * @param type the type the fileset is going to have
   * @param locations the storage locations of the fileset
   * @throws FilesetLocationOverlapException if another fileset overlaps one of the locations
   * @throws IOException if the other filesets cannot be read
   */
  public void checkNewLocations(
      NameIdentifier ident, long filesetId, Fileset.Type type, Collection<String> locations)
      throws IOException {
    Set<NameIdentifier> overlaps = findOverlaps(ident, filesetId, type, locations);
    if (!overlaps.isEmpty()) {
      LOG.warn(
          "Rejected the storage locations of the {} fileset {}: they overlap the ones of {}",
          type,
          ident,
          overlaps);
      throw new FilesetLocationOverlapException(overlaps);
    }
  }

  /**
   * Stores a fileset if {@link #checkNewLocations} passes, without letting another caller of this
   * method or of {@link EntityStore#executeWithMetalakeLock} register a fileset of the metalake
   * between the check and the write.
   *
   * @param <R> the type of the result of the write
   * @param ident the identifier of the fileset
   * @param filesetId the ID of the fileset
   * @param type the type of the fileset
   * @param locations the storage locations of the fileset
   * @param write stores the fileset
   * @return the result of the write
   * @throws FilesetLocationOverlapException if another fileset overlaps one of the locations
   * @throws IOException if the check or the write fails
   */
  public <R> R writeIfNotOverlapping(
      NameIdentifier ident,
      long filesetId,
      Fileset.Type type,
      Collection<String> locations,
      Executable<R, IOException> write)
      throws IOException {
    return store.executeWithMetalakeLock(
        ident.namespace().level(0),
        () -> {
          checkNewLocations(ident, filesetId, type, locations);
          return write.execute();
        });
  }

  private Set<NameIdentifier> findOverlaps(
      NameIdentifier ident, long filesetId, Fileset.Type type, Collection<String> locations)
      throws IOException {
    List<StorageLocationPath> paths =
        locations.stream().map(StorageLocationPath::of).collect(Collectors.toList());
    Set<NameIdentifier> overlaps = new LinkedHashSet<>();
    for (FilesetLocation other :
        store.listFilesetLocationsByPath(ident.namespace().level(0), paths)) {
      boolean itself = other.filesetId() == filesetId || other.filesetIdent().equals(ident);
      boolean dataAtRisk =
          type == Fileset.Type.MANAGED || other.filesetType() == Fileset.Type.MANAGED;
      if (!itself && dataAtRisk && paths.stream().anyMatch(parse(other)::overlaps)) {
        overlaps.add(other.filesetIdent());
      }
    }
    return overlaps;
  }

  private void forEachLocation(
      String metalake,
      @Nullable String catalog,
      @Nullable String schema,
      long afterRowId,
      Consumer<FilesetLocation> consumer)
      throws IOException {
    long lastRowId = afterRowId;
    List<FilesetLocation> page;
    do {
      page = store.listFilesetLocations(metalake, catalog, schema, lastRowId, PAGE_SIZE);
      for (FilesetLocation location : page) {
        consumer.accept(location);
        lastRowId = location.rowId();
      }
    } while (page.size() == PAGE_SIZE);
  }

  private static StorageLocationPath parse(FilesetLocation location) {
    StorageLocationPath path = StorageLocationPath.of(location.location());
    if (!path.isWellFormed()) {
      LOG.warn(
          "Fileset {} has a storage location that is not an absolute path or a URI: {}. It is "
              + "compared literally",
          location.filesetIdent(),
          location.location());
    }
    return path;
  }

  private static void refuseIfAny(NameIdentifier target, Set<NameIdentifier> conflicts) {
    if (!conflicts.isEmpty()) {
      LOG.warn(
          "Refused to drop {}: it would delete data of the filesets with overlapping storage "
              + "locations: {}",
          target,
          conflicts);
      throw new FilesetLocationInUseException(conflicts);
    }
  }

  /** Locations arranged by path, to find the ones that overlap a location without comparing all. */
  private static class PathIndex {
    private final NavigableMap<String, List<StorageLocationPath>> paths = new TreeMap<>();

    void add(StorageLocationPath path) {
      paths.computeIfAbsent(key(path), k -> new ArrayList<>()).add(path);
    }

    boolean isEmpty() {
      return paths.isEmpty();
    }

    boolean overlapsAny(StorageLocationPath other) {
      // Locations at or above the other one.
      StringBuilder key = new StringBuilder("/");
      if (anyOverlaps(paths.get(key.toString()), other)) {
        return true;
      }
      for (String segment : other.segments()) {
        key.append(segment).append('/');
        if (anyOverlaps(paths.get(key.toString()), other)) {
          return true;
        }
      }

      // Locations below the other one. Their keys start with its key, so they are adjacent.
      String prefix = key.toString();
      for (Map.Entry<String, List<StorageLocationPath>> entry :
          paths.tailMap(prefix, false).entrySet()) {
        if (!entry.getKey().startsWith(prefix)) {
          break;
        }
        if (anyOverlaps(entry.getValue(), other)) {
          return true;
        }
      }
      return false;
    }

    private static boolean anyOverlaps(
        @Nullable List<StorageLocationPath> candidates, StorageLocationPath other) {
      return candidates != null && candidates.stream().anyMatch(other::overlaps);
    }

    private static String key(StorageLocationPath path) {
      StringBuilder key = new StringBuilder("/");
      path.segments().forEach(segment -> key.append(segment).append('/'));
      return key.toString();
    }
  }
}

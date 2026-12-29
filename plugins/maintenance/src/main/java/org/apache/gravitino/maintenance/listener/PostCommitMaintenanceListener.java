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
package org.apache.gravitino.maintenance.listener;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.Config;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.listener.api.EventListenerPlugin;
import org.apache.gravitino.listener.api.event.Event;
import org.apache.gravitino.maintenance.MaintenanceActionManager;
import org.apache.gravitino.maintenance.scheduler.AutocommitDataSources;
import org.apache.gravitino.maintenance.scheduler.job.commit.CommitJobClient;
import org.apache.gravitino.maintenance.scheduler.job.commit.CommitJobPlanner;
import org.apache.gravitino.storage.relational.service.PolicyMetaService;
import org.apache.gravitino.storage.relational.service.TableMetaService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Wakes commit maintenance after a successful IRC table update (§5.2.3): filters the event to
 * data-changing commits and calls {@link CommitJobClient#scheduleNow}.
 *
 * <p>Register with {@code gravitino.eventListener.names} / {@code .{name}.class}. Uses the event
 * class name (not a compile dependency on {@code iceberg-rest-server}) so TMS can load when IRC
 * events are absent from the classpath.
 *
 * <p>This listener is a second composition root for the commit path (loaded by the event-listener
 * framework, not by {@code TableMaintenanceRESTFeature}).
 */
public class PostCommitMaintenanceListener implements EventListenerPlugin {

  private static final Logger LOG = LoggerFactory.getLogger(PostCommitMaintenanceListener.class);

  /** FQCN of the IRC post-event that wakes commit maintenance. */
  static final String ICEBERG_UPDATE_TABLE_EVENT =
      "org.apache.gravitino.listener.api.event.IcebergUpdateTableEvent";

  private static final String ADD_SNAPSHOT_CLASS = "org.apache.iceberg.MetadataUpdate$AddSnapshot";

  private static final String REPLACE = "replace";

  private static final Set<String> DATA_OPERATIONS = Set.of("append", "overwrite", "delete");

  private static final String[] CHANGE_COUNT_KEYS = {
    "added-data-files",
    "deleted-data-files",
    "added-delete-files",
    "added-position-delete-files",
    "added-equality-delete-files",
    "added-dvs",
    "removed-delete-files",
    "removed-position-delete-files",
    "removed-equality-delete-files",
    "removed-dvs",
    "added-records",
    "deleted-records",
    "added-position-deletes",
    "added-equality-deletes",
    "removed-position-deletes",
    "removed-equality-deletes"
  };

  private CommitJobClient commitJobClient;

  @Override
  public void init(Map<String, String> properties) throws RuntimeException {
    // No listener-specific properties yet.
  }

  @Override
  public void start() throws RuntimeException {
    GravitinoEnv env = GravitinoEnv.getInstance();
    Config gravitinoConfig = env.config();
    if (gravitinoConfig == null) {
      throw new IllegalStateException("GravitinoEnv config is not available");
    }
    CommitJobPlanner planner =
        new CommitJobPlanner(
            gravitinoConfig,
            MaintenanceActionManager.getInstance(),
            TableMetaService.getInstance(),
            PolicyMetaService.getInstance(),
            env.entityStore());
    this.commitJobClient = new CommitJobClient(AutocommitDataSources.entityStore(), planner);
    LOG.info("PostCommitMaintenanceListener started");
  }

  @Override
  public void stop() throws RuntimeException {
    commitJobClient = null;
  }

  @Override
  public Mode mode() {
    return Mode.ASYNC_ISOLATED;
  }

  @Override
  public void onPostEvent(Event postEvent) throws RuntimeException {
    if (postEvent == null || !ICEBERG_UPDATE_TABLE_EVENT.equals(postEvent.getClass().getName())) {
      return;
    }
    CommitJobClient client = commitJobClient;
    if (client == null) {
      LOG.debug("Ignoring IcebergUpdateTableEvent; commit-job client is not started");
      return;
    }
    if (!isDataChangingCommit(postEvent)) {
      LOG.debug(
          "Ignoring IcebergUpdateTableEvent for {}; update does not add or remove data files",
          postEvent.identifier());
      return;
    }
    client.scheduleNow(postEvent.identifier());
  }

  /**
   * Returns whether {@code event} is an Iceberg REST update that changes table data.
   *
   * @param event Iceberg update post-event
   * @return {@code true} when the update adds an {@code append}, {@code overwrite}, or {@code
   *     delete} snapshot with data or delete-file changes
   */
  static boolean isDataChangingCommit(Event event) {
    if (event == null) {
      return false;
    }
    try {
      Object request = invoke(event, "createTableRequest");
      if (request == null) {
        return false;
      }
      Object updates = invoke(request, "updates");
      if (!(updates instanceof List)) {
        return false;
      }
      for (Object update : (List<?>) updates) {
        if (update != null
            && ADD_SNAPSHOT_CLASS.equals(update.getClass().getName())
            && isDataChangingSnapshot(invoke(update, "snapshot"))) {
          return true;
        }
      }
      return false;
    } catch (ReflectiveOperationException | RuntimeException e) {
      LOG.warn("Failed to inspect IcebergUpdateTableEvent for data changes: {}", e.toString());
      return false;
    }
  }

  private static boolean isDataChangingSnapshot(Object snapshot)
      throws ReflectiveOperationException {
    if (snapshot == null) {
      return false;
    }
    Object operation = invoke(snapshot, "operation");
    String op = operation instanceof String ? (String) operation : null;
    if (REPLACE.equals(op)) {
      return false;
    }
    Object summary = invoke(snapshot, "summary");
    if (summary instanceof Map && hasPositiveChangeCount((Map<?, ?>) summary)) {
      return op == null || DATA_OPERATIONS.contains(op);
    }
    return false;
  }

  private static boolean hasPositiveChangeCount(Map<?, ?> summary) {
    for (String key : CHANGE_COUNT_KEYS) {
      if (positiveCount(summary.get(key))) {
        return true;
      }
    }
    return false;
  }

  private static boolean positiveCount(Object value) {
    if (value == null) {
      return false;
    }
    try {
      return Long.parseLong(value.toString()) > 0;
    } catch (NumberFormatException e) {
      return false;
    }
  }

  private static Object invoke(Object target, String method) throws ReflectiveOperationException {
    return findPublicMethod(target.getClass(), method).invoke(target);
  }

  private static Method findPublicMethod(Class<?> type, String method)
      throws NoSuchMethodException {
    Method found = findPublicMethodOrNull(type, method);
    if (found == null) {
      throw new NoSuchMethodException(type.getName() + "." + method);
    }
    return found;
  }

  private static Method findPublicMethodOrNull(Class<?> type, String method) {
    if (type == null) {
      return null;
    }
    if (Modifier.isPublic(type.getModifiers())) {
      try {
        return type.getMethod(method);
      } catch (NoSuchMethodException ignored) {
        // Look through public interfaces and the public superclass.
      }
    }
    for (Class<?> iface : type.getInterfaces()) {
      Method found = findPublicMethodOrNull(iface, method);
      if (found != null) {
        return found;
      }
    }
    return findPublicMethodOrNull(type.getSuperclass(), method);
  }
}

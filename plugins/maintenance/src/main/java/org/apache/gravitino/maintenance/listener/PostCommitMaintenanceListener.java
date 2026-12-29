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

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.util.Map;
import org.apache.gravitino.Config;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.json.JsonUtils;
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
 * events are absent from the classpath. Iceberg REST runs in an isolated class loader, so this
 * listener reads the generic request JSON from {@link Event#customInfo()} and parses the update
 * itself.
 *
 * <p>This listener is a second composition root for the commit path (loaded by the event-listener
 * framework, not by {@code TableMaintenanceRESTFeature}).
 */
public class PostCommitMaintenanceListener implements EventListenerPlugin {

  private static final Logger LOG = LoggerFactory.getLogger(PostCommitMaintenanceListener.class);

  /** FQCN of the IRC post-event that wakes commit maintenance. */
  static final String ICEBERG_UPDATE_TABLE_EVENT =
      "org.apache.gravitino.listener.api.event.IcebergUpdateTableEvent";

  /** Generic custom-info key for the serialized Iceberg REST request. */
  static final String ICEBERG_REQUEST_INFO_KEY = "iceberg.request";

  private static final String ADD_SNAPSHOT_ACTION = "add-snapshot";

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
    String requestJson = event.customInfo().get(ICEBERG_REQUEST_INFO_KEY);
    if (requestJson == null || requestJson.isEmpty()) {
      return false;
    }
    try {
      JsonNode updates = JsonUtils.anyFieldMapper().readTree(requestJson).get("updates");
      if (updates == null || !updates.isArray()) {
        return false;
      }
      for (JsonNode update : updates) {
        if (update == null || !ADD_SNAPSHOT_ACTION.equals(update.path("action").asText())) {
          continue;
        }
        JsonNode snapshot = update.get("snapshot");
        if (snapshot == null || snapshot.isNull()) {
          continue;
        }
        String operation = textOrNull(snapshot.get("operation"));
        if (operation == null) {
          JsonNode summary = snapshot.get("summary");
          operation = summary == null ? null : textOrNull(summary.get("operation"));
        }
        if ("replace".equals(operation)) {
          continue;
        }
        if (operation != null
            && !"append".equals(operation)
            && !"overwrite".equals(operation)
            && !"delete".equals(operation)) {
          continue;
        }
        if (hasDataFileChange(snapshot.get("summary"))) {
          return true;
        }
      }
      return false;
    } catch (IOException | RuntimeException e) {
      LOG.warn("Failed to inspect IcebergUpdateTableEvent for data changes: {}", e.toString());
      return false;
    }
  }

  private static boolean hasDataFileChange(JsonNode summary) {
    if (summary == null || !summary.isObject()) {
      return false;
    }
    for (String key : CHANGE_COUNT_KEYS) {
      JsonNode value = summary.get(key);
      if (value == null || value.isNull()) {
        continue;
      }
      try {
        if (Long.parseLong(value.asText()) > 0) {
          return true;
        }
      } catch (NumberFormatException ignored) {
        // Ignore a non-numeric summary value and keep checking the other keys.
      }
    }
    return false;
  }

  private static String textOrNull(JsonNode node) {
    if (node == null || node.isNull() || node.asText().isEmpty()) {
      return null;
    }
    return node.asText();
  }
}

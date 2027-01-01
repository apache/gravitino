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
package org.apache.gravitino.trino.connector.catalog;

import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.airlift.log.Logger;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.security.ConnectorIdentity;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.credential.CredentialInfos;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.RESTException;
import org.apache.gravitino.trino.connector.GravitinoConfig;
import org.apache.gravitino.trino.connector.GravitinoErrorCode;
import org.apache.gravitino.trino.connector.catalog.iceberg.IcebergConnectorAdapter;
import org.apache.gravitino.trino.connector.catalog.iceberg.IcebergRestUriDiscovery;
import org.apache.gravitino.trino.connector.metadata.GravitinoCatalog;
import org.apache.gravitino.trino.connector.security.GravitinoAuthProvider;

/**
 * This class has the following main functions:
 *
 * <pre>
 * 1. Load catalogs from the Apache Gravitino server and create
 * catalog contexts.
 * 2. Manage all catalog context instances, which primarily handle communication
 * with Trino through Gravitino connectors and inner connectors related to the engine.
 * </pre>
 */
public class CatalogConnectorManager {
  private static final Logger LOG = Logger.get(CatalogConnectorManager.class);

  private static final int NUMBER_EXECUTOR_THREAD = 1;
  private static final int LOAD_METALAKE_TIMEOUT = 60;

  private int metadataUpdateIntervalSecond = 10;

  private final ScheduledExecutorService executorService;
  private final CatalogRegister catalogRegister;
  private final CatalogConnectorFactory catalogConnectorFactory;

  private final ConcurrentHashMap<String, CatalogConnectorContext> catalogConnectors =
      new ConcurrentHashMap<>();

  // Publish catalog ownership before initializing its backend. Failed connector initialization
  // must not cause a Gravitino catalog to be treated as a native catalog by the visibility filter.
  private final Map<String, NameIdentifier> catalogIdentifiers = new ConcurrentHashMap<>();

  // The registration state of every catalog seen by the load loop, keyed by the metalake and the
  // Trino catalog name (see stateKey), since two metalakes can report the same Trino catalog name
  // when every metalake is loaded with unqualified names. Written only by the load loop thread,
  // read by query threads through the system tables and by stored procedure threads through
  // describeRegistrationFailure().
  private final ConcurrentHashMap<String, CatalogRegistrationState> catalogStates =
      new ConcurrentHashMap<>();

  // The last error reported by each metalake, keyed by the metalake name.
  private final ConcurrentHashMap<String, String> metalakeErrors = new ConcurrentHashMap<>();

  private volatile boolean trinoReachable = false;
  private volatile long lastLoadAttemptTimeMs = 0L;
  // The outcome of the last completed load attempt: its success time, error and consecutive
  // failure count always change together, so they are published through one volatile reference
  // rather than as separate fields. Reading them independently would let a query thread observe
  // a combination from two different load attempts, e.g. a fresh success time next to a stale
  // error that a concurrent recordLoadSuccess() had not cleared yet.
  private volatile LoadOutcome loadOutcome = new LoadOutcome(false, 0L, null, 0L, Map.of());

  private String targetMetalake;
  private final Map<String, GravitinoMetalake> metalakes = new ConcurrentHashMap<>();
  private final IcebergRestUriDiscovery icebergRestUriDiscovery = new IcebergRestUriDiscovery();

  private GravitinoAdminClient gravitinoClient;
  private volatile GravitinoConfig config;
  private TrinoCatalogNameHandler trinoCatalogNameHandler;

  /**
   * Constructs a new CatalogConnectorManager with the specified catalog register and catalog
   * connector factory.
   *
   * @param catalogRegister the catalog register
   * @param catalogFactory the catalog connector factory
   */
  public CatalogConnectorManager(
      CatalogRegister catalogRegister,
      CatalogConnectorFactory catalogFactory,
      TrinoCatalogNameHandler trinoCatalogNameHandler) {
    this.catalogRegister = catalogRegister;
    this.catalogConnectorFactory = catalogFactory;
    this.executorService = createScheduledThreadPoolExecutor();
    this.trinoCatalogNameHandler = trinoCatalogNameHandler;
  }

  private static ScheduledThreadPoolExecutor createScheduledThreadPoolExecutor() {
    return new ScheduledThreadPoolExecutor(
        NUMBER_EXECUTOR_THREAD,
        new ThreadFactoryBuilder()
            .setDaemon(true)
            .setNameFormat("gravitino-connector-schedule-%d")
            .setUncaughtExceptionHandler(
                (thread, throwable) ->
                    LOG.warn(throwable, "%s uncaught exception:", thread.getName()))
            .build());
  }

  /**
   * Configures the catalog connector manager with the specified Gravitino configuration and client.
   *
   * @param config the Gravitino configuration
   * @param client the Gravitino admin client
   */
  public void config(GravitinoConfig config, GravitinoAdminClient client) {
    updateConfig(config);
    if (client == null) {
      String authType =
          config.getClientConfig().getOrDefault(GravitinoAuthProvider.AUTH_TYPE_KEY, "none");
      LOG.info("Building Gravitino client with authType: %s", authType);
      try {
        this.gravitinoClient = GravitinoAuthProvider.build(config);
      } catch (IllegalArgumentException e) {
        throw new TrinoException(
            GravitinoErrorCode.GRAVITINO_ILLEGAL_ARGUMENT,
            "Invalid Gravitino client configuration for authType '"
                + authType
                + "': "
                + e.getMessage(),
            e);
      } catch (RuntimeException e) {
        throw new TrinoException(
            GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR,
            "Runtime failure while building Gravitino client with authType '"
                + authType
                + "': "
                + e.getMessage(),
            e);
      }
    } else {
      this.gravitinoClient = client;
    }
  }

  /**
   * Updates the Gravitino configuration, leaving the Gravitino client untouched.
   *
   * <p>Used to re-apply the configuration of the static connector when a dynamic connector created
   * the manager first, so that the catalog register is started with the `trino.jdbc.*` settings
   * that are only present in the static configuration.
   *
   * @param config the Gravitino configuration
   */
  public void updateConfig(GravitinoConfig config) {
    Preconditions.checkArgument(config != null, "config must not be null");
    this.config = config;
    // Propagate the authoritative config to the factory so adapters are refreshed and do not
    // retain the config of a dynamic connector that may have been created first.
    catalogConnectorFactory.updateConfig(config);
    this.metadataUpdateIntervalSecond = Integer.parseInt(config.getMetadataRefreshIntervalSecond());
    this.targetMetalake = config.getMetalake();
    // Parsed eagerly so a misconfigured value fails startup instead of surfacing every poll as an
    // unrelated "Load Metalake failed" error.
    config.isIcebergRestRoutingEnabled();
    if (config.usesDeprecatedSingleMetalakeKey()) {
      LOG.warn(
          "gravitino.use-single-metalake is deprecated, use gravitino.catalog-name-with-metalake "
              + "instead.");
    }
    if (!config.hasMetalake()) {
      LOG.info("gravitino.metalake is not set, the catalogs of every metalake are loaded.");
    }
  }

  /**
   * Starts the catalog connector manager with the specified Trino connector context.
   *
   * @throws Exception if the catalog connector manager fails to start
   */
  public void start() throws Exception {
    try {
      catalogRegister.init(config);
    } catch (Exception e) {
      // Release the connection init() may have opened before failing, so that a later attempt
      // does not leave it behind. The manager itself stays usable: a dynamic connector may
      // already be running against it.
      catalogRegister.close();
      throw e;
    }
    executorService.scheduleWithFixedDelay(
        this::loadMetalake,
        metadataUpdateIntervalSecond,
        metadataUpdateIntervalSecond,
        TimeUnit.SECONDS);
    LOG.info("Gravitino CatalogConnectorManager started.");
  }

  private void loadMetalake() {
    lastLoadAttemptTimeMs = System.currentTimeMillis();
    try {
      if (!catalogRegister.isTrinoReachable()) {
        // Report why the connection failed. "The Trino server is not reachable" alone reads the
        // same for a coordinator that is seconds from ready and for credentials that will never
        // work.
        String cause = catalogRegister.getLastConnectionError();
        String message =
            cause == null
                ? "The Trino server is not reachable"
                : "The Trino server is not reachable, the last connection attempt failed: " + cause;
        trinoReachable = false;
        // No metalake was touched, so the errors left over from earlier cycles say nothing
        // about this one.
        recordLoadFailure(message, null, Map.of(), true);
        return;
      }
      trinoReachable = true;

      // Iterated in the server's listing order, so that with unqualified catalog names a clash
      // between two metalakes first seen in the same cycle follows that order. Once a metalake
      // has registered a Trino name it keeps it across cycles (see the ownership check in
      // loadCatalogs), whatever the order becomes later.
      Set<String> usedMetalakes = new LinkedHashSet<>();
      if (!config.loadAllMetalakes()) {
        usedMetalakes.add(targetMetalake);
        metalakes.computeIfAbsent(targetMetalake, this::retrieveMetalake);
      } else {
        GravitinoMetalake[] allMetalakes = gravitinoClient.listMetalakes();
        for (GravitinoMetalake metalake : allMetalakes) {
          usedMetalakes.add(metalake.name());
          metalakes.put(metalake.name(), metalake);
        }
      }

      for (String usedMetalake : usedMetalakes) {
        try {
          GravitinoMetalake metalake = metalakes.get(usedMetalake);
          LOG.debug("Load metalake: %s", usedMetalake);
          icebergRestUriDiscovery.refresh(usedMetalake, config, gravitinoClient);
          loadCatalogs(metalake);
        } catch (Exception e) {
          recordMetalakeError(usedMetalake, e);
        }
      }

      pruneMissingMetalakes(usedMetalakes);

      if (metalakeErrors.isEmpty()) {
        recordLoadSuccess();
      } else {
        // Some metalake failed. The loop reaching its last line is not a health signal, so do not
        // advance the success time or clear the error, or load_status would report a healthy loop
        // while no catalog is being registered at all.
        recordLoadFailure(
            String.format(
                "%d of %d metalakes failed to load: %s",
                metalakeErrors.size(), usedMetalakes.size(), new TreeMap<>(metalakeErrors)),
            null);
      }
    } catch (Throwable t) {
      // Catch Throwable, not Exception: scheduleWithFixedDelay silently cancels the task forever
      // the first time the runnable throws, and loading a Trino connector plugin can raise
      // NoClassDefFoundError. A dead loop must not look like a healthy one.
      recordLoadFailure(toErrorMessage(t), t);
    }
  }

  private void pruneMissingMetalakes(Set<String> usedMetalakes) {
    // A metalake that was deleted, or that dropped out of the configuration, leaves its catalog
    // connectors, catalog rows and cached metalake handle behind. Without this its catalogs keep
    // reporting REGISTERED and stay live in Trino even though they no longer exist, and
    // getUsedMetalakes()/getMetalake() keep returning a metalake that isn't loaded anymore.
    for (Map.Entry<String, CatalogConnectorContext> entry : catalogConnectors.entrySet()) {
      GravitinoCatalog catalog = entry.getValue().getCatalog();
      if (usedMetalakes.contains(catalog.getMetalake())) {
        continue;
      }
      try {
        unloadCatalog(catalog);
      } catch (Exception e) {
        // The metalake is gone but the catalog is still registered in Trino. Record it, or the
        // pruning below would drop the row and the table would report nothing at all about a
        // catalog that still shows up in SHOW CATALOGS.
        recordCatalogState(
            CatalogRegistrationState.failed(
                catalog.getMetalake(),
                catalog.getName(),
                entry.getKey(),
                catalog.getProvider(),
                "The metalake was removed but the catalog could not be unregistered from Trino: "
                    + toErrorMessage(e)),
            e);
      }
    }

    // A catalog whose connector could not be removed from Trino keeps its state, the same way the
    // per-catalog pruning in loadCatalogs() does, so the failure recorded just above stays visible
    // for as long as the connector still shows up in SHOW CATALOGS.
    catalogStates
        .values()
        .removeIf(
            state -> !usedMetalakes.contains(state.getMetalake()) && !hasLiveConnector(state));
    catalogIdentifiers
        .entrySet()
        .removeIf(
            entry ->
                !usedMetalakes.contains(entry.getValue().namespace().level(0))
                    && canReleaseCatalogName(entry));
    metalakeErrors.keySet().removeIf(metalakeName -> !usedMetalakes.contains(metalakeName));
    metalakes.keySet().removeIf(metalakeName -> !usedMetalakes.contains(metalakeName));
  }

  private void recordLoadSuccess() {
    if (loadOutcome.lastError != null) {
      LOG.info("The Gravitino catalog load loop recovered.");
    }
    loadOutcome = new LoadOutcome(trinoReachable, System.currentTimeMillis(), null, 0, Map.of());
  }

  private void recordLoadFailure(String message, Throwable cause) {
    recordLoadFailure(message, cause, Map.copyOf(metalakeErrors), false);
  }

  /**
   * @param awaitingTrino whether the attempt stopped at the reachability check, which is the normal
   *     state during startup and the only failure this reports quietly. Passed in rather than read
   *     from the field, which outlives the cycle: a plugin failing to load while Trino happens to
   *     be down is still an error worth an ERROR line and a stack trace.
   */
  private void recordLoadFailure(
      String message,
      Throwable cause,
      Map<String, String> attemptMetalakeErrors,
      boolean awaitingTrino) {
    LoadOutcome previous = loadOutcome;
    boolean changed = !Objects.equals(previous.lastError, message);
    loadOutcome =
        new LoadOutcome(
            trinoReachable,
            previous.lastSuccessTimeMs,
            message,
            previous.consecutiveFailures + 1,
            attemptMetalakeErrors);
    if (awaitingTrino) {
      // Waiting for Trino is the normal state during startup, and a repeat of it is just as
      // normal, so this branch comes before the ones that escalate.
      LOG.info("%s", message);
    } else if (changed) {
      LOG.error("Failed to load catalogs from the Gravitino server: %s", withCause(message, cause));
    } else {
      LOG.warn("Failed to load catalogs from the Gravitino server: %s", withCause(message, cause));
    }
  }

  private void recordMetalakeError(String metalakeName, Throwable cause) {
    String message = toErrorMessage(cause);
    String previous = metalakeErrors.put(metalakeName, message);
    if (!Objects.equals(previous, message)) {
      LOG.error("Load metalake %s failed: %s", metalakeName, withCause(message, cause));
    } else {
      LOG.warn("Load metalake %s failed: %s", metalakeName, withCause(message, cause));
    }
  }

  /**
   * The message, followed by the rendered throwable when there is one.
   *
   * <p>A failure the load loop reports is not always tied to a single exception: waiting for the
   * Trino server and the summary of several failed metalakes both stand on their own. Rendering a
   * missing cause would throw right where an error is being reported, and the loop's own catch
   * would then replace the real message with that secondary failure.
   */
  private static String withCause(String message, @Nullable Throwable cause) {
    return cause == null
        ? message
        : message + System.lineSeparator() + CatalogRegister.describe(cause);
  }

  private static String toErrorMessage(Throwable e) {
    // Redact here rather than on the exceptions themselves: a failed CREATE CATALOG carries the
    // credentials it embedded, and this is the single point where that chain is turned into the
    // text the catalog_status and load_status tables report.
    return CatalogRegister.redactSecrets(describeFailure(e));
  }

  private static String describeFailure(Throwable e) {
    // Report the root cause: the actual reason a registration failed, such as "Access Denied:
    // Cannot create catalog", is wrapped in several layers of TrinoException by the time it gets
    // here, and the outer messages say nothing a user can act on. The outermost message is kept
    // as a prefix because it names the subsystem that failed.
    Throwable rootCause;
    try {
      rootCause = Throwables.getRootCause(e);
    } catch (IllegalArgumentException cycleDetected) {
      // Throwables.getRootCause() throws instead of returning a best-effort answer when the
      // cause chain loops back on itself. This runs on the single load loop thread, so falling
      // back to the exception itself is safer than letting that escape: an uncaught exception
      // would cancel the loop permanently.
      rootCause = e;
    }
    String rootMessage = describeThrowable(rootCause);
    if (rootCause == e) {
      return rootMessage;
    }
    String outerMessage = e.getMessage();
    return StringUtils.isBlank(outerMessage) || outerMessage.contains(rootMessage)
        ? rootMessage
        : outerMessage + ": " + rootMessage;
  }

  private static String describeThrowable(Throwable e) {
    String message = e.getMessage();
    return StringUtils.isBlank(message) ? e.getClass().getName() : message;
  }

  /**
   * Retrieves a metalake by its name.
   *
   * @param metalakeName the name of the metalake
   * @return the metalake
   * @throws TrinoException if the metalake does not exist
   */
  public GravitinoMetalake retrieveMetalake(String metalakeName) {
    try {
      return gravitinoClient.loadMetalake(metalakeName);
    } catch (NoSuchMetalakeException e) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_METALAKE_NOT_EXISTS,
          "Metalake " + metalakeName + " not exists.");
    }
  }

  private void loadCatalogs(GravitinoMetalake metalake) {
    String metalakeName = metalake.name();
    // Keyed by name in listing order. Read with their details in a single request, so that a
    // refresh costs the server one call instead of one per catalog.
    Map<String, Catalog> allCatalogs = new LinkedHashMap<>();
    try {
      for (Catalog catalog : metalake.listCatalogsInfo()) {
        allCatalogs.put(catalog.name(), catalog);
      }
    } catch (Exception e) {
      // Keep the existing catalog states untouched, a transient listing failure must not turn
      // healthy catalogs into failed ones. The load status system table reports the cause.
      recordMetalakeError(metalakeName, e);
      return;
    }
    metalakeErrors.remove(metalakeName);

    // The Trino names of every catalog the Gravitino server currently reports, including the
    // catalogs that are intentionally not registered.
    Set<String> presentTrinoNames = new HashSet<>();
    List<String> catalogNames = new ArrayList<>();
    for (String catalogName : allCatalogs.keySet()) {
      String trinoCatalogName = getTrinoCatalogName(metalakeName, catalogName);
      presentTrinoNames.add(trinoCatalogName);
      if (skipCatalog(trinoCatalogName)) {
        recordCatalogState(
            CatalogRegistrationState.skipped(
                metalakeName,
                catalogName,
                trinoCatalogName,
                "Matched gravitino.trino.skip-catalog-patterns"),
            null);
        continue;
      }
      catalogNames.add(catalogName);
    }

    LOG.debug("Load metalake %s's catalogs. catalogs: %s.", metalakeName, catalogNames);

    // Delete those catalogs that have been deleted in Gravitino server
    Set<String> catalogNameStrings = new HashSet<>();
    for (String catalogName : catalogNames) {
      catalogNameStrings.add(getTrinoCatalogName(metalakeName, catalogName));
    }

    for (Map.Entry<String, CatalogConnectorContext> entry : catalogConnectors.entrySet()) {
      if (!catalogNameStrings.contains(entry.getKey())
          &&
          // Skip the catalog doesn't belong to this metalake.
          entry.getValue().getMetalake().name().equals(metalakeName)) {
        try {
          unloadCatalog(entry.getValue().getCatalog());
        } catch (Exception e) {
          // The catalog is still registered in Trino. Record it, or the pruning below would drop
          // the row and the table would report nothing at all about a catalog that still shows
          // up in SHOW CATALOGS. This branch unloads for two different reasons, and saying the
          // catalog was deleted when it is merely skipped would send its owner looking in the
          // wrong place: presentTrinoNames still holds the ones Gravitino reports.
          GravitinoCatalog catalog = entry.getValue().getCatalog();
          String reason =
              presentTrinoNames.contains(entry.getKey())
                  ? "The catalog matches gravitino.trino.skip-catalog-patterns but could not be "
                      + "unregistered from Trino: "
                  : "The catalog was deleted in Gravitino but could not be unregistered from "
                      + "Trino: ";
          recordCatalogState(
              CatalogRegistrationState.failed(
                  metalakeName,
                  catalog.getName(),
                  entry.getKey(),
                  catalog.getProvider(),
                  reason + toErrorMessage(e)),
              e);
        }
      }
    }

    // Drop the states of catalogs that no longer exist in the Gravitino server, including the
    // states of catalogs that never had a connector. A catalog whose connector could not be
    // removed from Trino is kept, so that its failure stays visible for as long as it is real.
    catalogStates
        .values()
        .removeIf(
            state ->
                state.getMetalake().equals(metalakeName)
                    && !presentTrinoNames.contains(state.getTrinoCatalogName())
                    && !hasLiveConnector(state));

    // Failed initializations have ownership but no live connector to unload. Only a successful
    // listing can confirm deletion. Keep ownership when unregistering a live connector failed.
    catalogIdentifiers
        .entrySet()
        .removeIf(
            entry ->
                entry.getValue().namespace().level(0).equals(metalakeName)
                    && !allCatalogs.containsKey(entry.getValue().name())
                    && canReleaseCatalogName(entry));

    // Load new catalogs belows to the metalake.
    for (String catalogName : catalogNames) {
      String trinoCatalogName = getTrinoCatalogName(metalakeName, catalogName);
      // With unqualified names a catalog of another metalake may already hold this Trino name.
      // The first one registered keeps it; this one is reported and left alone, so that it is
      // neither loaded over the existing connector nor treated as a refresh of it.
      CatalogConnectorContext existing = catalogConnectors.get(trinoCatalogName);
      if (existing != null && !existing.getCatalog().getMetalake().equals(metalakeName)) {
        recordCatalogState(
            CatalogRegistrationState.failed(
                metalakeName,
                catalogName,
                trinoCatalogName,
                null,
                String.format(
                    "Trino catalog name %s is already registered by metalake %s. Rename the "
                        + "catalog or set gravitino.catalog-name-with-metalake=true",
                    trinoCatalogName, existing.getCatalog().getMetalake())),
            null);
        continue;
      }
      // Known before the catalog is even loaded, since it only depends on the name.
      boolean alreadyRegistered = existing != null;
      // Tracked outside the try so that a failure can still report the provider it knows about.
      String provider = null;
      try {
        Catalog catalog = allCatalogs.get(catalogName);
        // Registration deliberately carries only the visible properties. The resolved secrets are
        // added by each node in createCatalogConnectorContext(), so that they never reach the
        // CREATE CATALOG statement, the catalog properties file Trino persists from it, or
        // anything that quotes either of them back.
        GravitinoCatalog gravitinoCatalog =
            new GravitinoCatalog(metalakeName, catalog, visibleProps(catalog));
        provider = gravitinoCatalog.getProvider();
        if ("false"
            .equalsIgnoreCase(gravitinoCatalog.getProperties().get(Catalog.PROPERTY_IN_USE))) {
          String reason = "The catalog is not in use";
          if (!alreadyRegistered || unloadIneligible(gravitinoCatalog, trinoCatalogName, reason)) {
            recordCatalogState(
                CatalogRegistrationState.skipped(
                    metalakeName, catalogName, trinoCatalogName, reason),
                null);
          }
          continue;
        }
        // Checked before the already-registered path: a catalog can be dropped and recreated
        // under the same name with a type or provider this connector cannot serve, and treating
        // it as a refresh would leave Trino serving a catalog that no longer qualifies.
        String unsupportedReason = unsupportedReason(catalog, gravitinoCatalog);
        if (unsupportedReason != null) {
          if (alreadyRegistered
              && !unloadIneligible(gravitinoCatalog, trinoCatalogName, unsupportedReason)) {
            // Still live in Trino, so reporting it as merely unsupported would hide that it is
            // also still being served.
            continue;
          }
          recordCatalogState(
              CatalogRegistrationState.unsupported(
                  metalakeName,
                  catalogName,
                  trinoCatalogName,
                  gravitinoCatalog.getProvider(),
                  unsupportedReason),
              null);
        } else if (alreadyRegistered) {
          // Reload catalogs that have been updated in Gravitino server. The state is recorded
          // either way, so that last_attempt_time keeps saying when the catalog was last looked
          // at; only a reload that actually re-registered stamps a new success time.
          recordCatalogState(
              reloadCatalog(gravitinoCatalog)
                  ? CatalogRegistrationState.succeeded(gravitinoCatalog, trinoCatalogName)
                  : CatalogRegistrationState.unchanged(gravitinoCatalog, trinoCatalogName),
              null);
        } else {
          loadCatalog(gravitinoCatalog);
          recordCatalogState(
              CatalogRegistrationState.succeeded(gravitinoCatalog, trinoCatalogName), null);
        }
      } catch (Exception e) {
        // reloadCatalog() unregisters the old connector before re-registering; if the
        // re-register then fails, the catalog is no longer in catalogConnectors even though
        // alreadyRegistered was true when this iteration started. Re-check the live map instead
        // of trusting the pre-try snapshot, or a reload failure gets reported as "still
        // registered" when the catalog has actually dropped out of Trino.
        boolean stillRegistered = catalogConnectors.containsKey(trinoCatalogName);
        if (alreadyRegistered && stillRegistered) {
          // The catalog is still registered and visible via SHOW CATALOGS; a transient failure to
          // refresh it must not flip it to FAILED and hide that it is still usable.
          LOG.warn(
              "Failed to refresh already-registered catalog %s: %s",
              trinoCatalogName, withCause(toErrorMessage(e), e));
        } else {
          recordCatalogState(
              CatalogRegistrationState.failed(
                  metalakeName, catalogName, trinoCatalogName, provider, toErrorMessage(e)),
              e);
        }
      }
    }
  }

  private void recordCatalogState(CatalogRegistrationState newState, Throwable cause) {
    // Merge under compute() so the history carried over cannot be lost to a concurrent record.
    CatalogRegistrationState[] seen = new CatalogRegistrationState[1];
    CatalogRegistrationState state =
        catalogStates.compute(
            stateKey(newState.getMetalake(), newState.getTrinoCatalogName()),
            (name, previous) -> {
              seen[0] = previous;
              return newState.withHistoryOf(previous);
            });
    CatalogRegistrationState previous = seen[0];
    boolean changed =
        previous == null
            || previous.getStatus() != state.getStatus()
            || !Objects.equals(previous.getLastError(), state.getLastError());
    if (!changed) {
      LOG.debug("Catalog %s registration state unchanged: %s", state.getTrinoCatalogName(), state);
      return;
    }

    if (state.getStatus() == CatalogRegistrationState.Status.REGISTERED) {
      LOG.info("Catalog %s is registered in Trino.", state.getTrinoCatalogName());
    } else if (state.getStatus() == CatalogRegistrationState.Status.FAILED) {
      LOG.error(
          "Failed to register catalog %s in Trino: %s",
          state.getTrinoCatalogName(), withCause(state.getLastError(), cause));
    } else {
      LOG.warn(
          "Catalog %s is not registered in Trino (%s): %s",
          state.getTrinoCatalogName(), state.getStatus(), state.getLastError());
    }
  }

  /**
   * Unregisters a catalog that is live in Trino but no longer eligible.
   *
   * @return true if it is gone from Trino, false if it is still there and was reported as failed
   */
  private boolean unloadIneligible(
      GravitinoCatalog catalog, String trinoCatalogName, String reason) {
    try {
      unloadCatalog(catalog);
      return true;
    } catch (Exception e) {
      recordCatalogState(
          CatalogRegistrationState.failed(
              catalog.getMetalake(),
              catalog.getName(),
              trinoCatalogName,
              catalog.getProvider(),
              reason + " but could not be unregistered from Trino: " + toErrorMessage(e)),
          e);
      return false;
    }
  }

  /**
   * Why this connector cannot serve the catalog, or null when it can.
   *
   * @param catalog the catalog as the Gravitino server reports it
   * @param gravitinoCatalog the same catalog as it would be registered
   */
  @Nullable
  private String unsupportedReason(Catalog catalog, GravitinoCatalog gravitinoCatalog) {
    if (catalog.type() != Catalog.Type.RELATIONAL) {
      return String.format(
          "Only relational catalogs are supported, the catalog type is %s", catalog.type());
    }
    Set<String> supported = catalogConnectorFactory.getSupportedCatalogProviders();
    if (!supported.contains(gravitinoCatalog.getProvider())) {
      return String.format(
          "The catalog provider %s is not supported, the supported providers are %s",
          gravitinoCatalog.getProvider(), supported);
    }
    return null;
  }

  /**
   * Re-registers a catalog whose definition changed.
   *
   * @return true if the catalog was re-registered, false if it was already up to date
   */
  private boolean reloadCatalog(GravitinoCatalog catalog) {
    String catalogFullName = getTrinoCatalogName(catalog);
    GravitinoCatalog oldCatalog = catalogConnectors.get(catalogFullName).getCatalog();
    // The discovered Iceberg REST endpoint is embedded into the catalog independently of
    // Gravitino's own lastModifiedTime, so it is checked as a separate reload trigger.
    boolean icebergRestUriChanged =
        IcebergConnectorAdapter.hasDiscoveredIcebergRestUriChanged(catalog, oldCatalog, config);
    if (catalog.getLastModifiedTime() <= oldCatalog.getLastModifiedTime()
        && !icebergRestUriChanged) {
      return false;
    }

    catalogRegister.unregisterCatalog(catalogFullName);
    catalogConnectors.remove(catalogFullName);
    catalogIdentifiers.remove(
        CatalogRegister.trinoCatalogName(catalogFullName),
        NameIdentifier.of(catalog.getMetalake(), catalog.getName()));

    loadCatalogImpl(catalog);
    LOG.info("Update catalog '%s' in metalake %s successfully.", catalog, catalog.getMetalake());
    return true;
  }

  private void loadCatalog(GravitinoCatalog catalog) {
    loadCatalogImpl(catalog);
    LOG.info("Load catalog %s in metalake %s successfully.", catalog, catalog.getMetalake());
  }

  private void loadCatalogImpl(GravitinoCatalog catalog) {
    try {
      catalogRegister.registerCatalog(getTrinoCatalogName(catalog), catalog);
    } catch (Exception e) {
      String message =
          String.format("Failed to create internal catalog connector. The catalog is: %s", catalog);
      // Debug only: the caller always rethrows and, when this leaves a catalog unregistered,
      // records it via recordCatalogState() which logs the full cause chain at ERROR. Logging
      // it again here at ERROR would duplicate that.
      LOG.debug("%s", withCause(message, e));
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_CREATE_INTERNAL_CONNECTOR_ERROR, message, e);
    }
  }

  private void unloadCatalog(GravitinoCatalog catalog) {
    String catalogFullName = getTrinoCatalogName(catalog);
    catalogRegister.unregisterCatalog(catalogFullName);
    catalogConnectors.remove(catalogFullName);
    catalogIdentifiers.remove(
        CatalogRegister.trinoCatalogName(catalogFullName),
        NameIdentifier.of(catalog.getMetalake(), catalog.getName()));
    // Not removing catalogStates here: the caller may have just recorded a SKIPPED state for a
    // catalog that still exists in Gravitino, and unconditionally clearing it here would wipe
    // that state out in the same load cycle. The pruning in loadCatalogs() drops states for
    // catalogs that are genuinely gone, once this method's caller has finished this cycle.
    LOG.info(
        "Remove catalog '%s' in metalake %s successfully.",
        catalog.getName(), catalog.getMetalake());
  }

  /**
   * Retrieves the catalog connector context for the specified catalog name.
   *
   * @param catalogName the name of the catalog
   * @return the catalog connector context
   */
  public CatalogConnectorContext getCatalogConnector(String catalogName) {
    return catalogConnectors.get(catalogName);
  }

  /**
   * Retrieves the catalog connector context of a Gravitino catalog. With unqualified catalog names
   * the Trino name may be held by a catalog of another metalake, which is not the one asked for.
   *
   * @param metalake the metalake the catalog belongs to
   * @param catalogName the name of the catalog in Gravitino
   * @return the catalog connector context, or null if this catalog is not registered
   */
  @Nullable
  public CatalogConnectorContext getCatalogConnector(String metalake, String catalogName) {
    CatalogConnectorContext context =
        catalogConnectors.get(getTrinoCatalogName(metalake, catalogName));
    return context != null && context.getCatalog().getMetalake().equals(metalake) ? context : null;
  }

  /**
   * Checks if a catalog connector exists for the specified catalog name.
   *
   * @param catalogName the name of the catalog
   * @return true if the catalog connector exists, false otherwise
   */
  public boolean catalogConnectorExist(String catalogName) {
    return catalogConnectors.containsKey(catalogName);
  }

  /**
   * Retrieves all catalogs managed by this connector manager.
   *
   * @return a list of Gravitino catalogs
   */
  public List<GravitinoCatalog> getCatalogs() {
    return catalogConnectors.values().stream().map(CatalogConnectorContext::getCatalog).toList();
  }

  /**
   * Returns the ownership of Trino catalogs, including catalogs whose initialization failed.
   *
   * @return Gravitino identifiers keyed by normalized Trino catalog name
   */
  public Map<String, NameIdentifier> getCatalogIdentifiers() {
    return Map.copyOf(catalogIdentifiers);
  }

  /**
   * Returns whether queries forward the caller's credentials to Gravitino.
   *
   * @return true when per-user authorization is enabled
   */
  public boolean isUserForwardingEnabled() {
    return config.isForwardUser();
  }

  /**
   * Lists catalog names authorized by Gravitino for the caller in each requested metalake.
   * Authorization results are read on every call so revocations and credential changes take effect.
   *
   * @param identity the caller's identity and forwarded credentials
   * @param metalakeNames the metalakes to list
   * @return catalog names keyed by metalake
   */
  public Map<String, Set<String>> listCatalogsForUser(
      ConnectorIdentity identity, Set<String> metalakeNames) {
    Map<String, Set<String>> visible = new HashMap<>();
    Map<String, String> clientConfig = config.getClientConfig();
    String credentialKey =
        clientConfig.getOrDefault(
            GravitinoAuthProvider.USER_TOKEN_CREDENTIAL_KEY,
            GravitinoAuthProvider.DEFAULT_USER_TOKEN_CREDENTIAL_KEY);
    if (config.isForwardUser()
        && "oauth2".equalsIgnoreCase(clientConfig.get(GravitinoAuthProvider.AUTH_TYPE_KEY))
        && StringUtils.isBlank(identity.getExtraCredentials().get(credentialKey))) {
      metalakeNames.forEach(name -> visible.put(name, Set.of()));
      return visible;
    }
    try (GravitinoAdminClient userClient = createUserClient(identity)) {
      for (String metalakeName : metalakeNames) {
        try {
          visible.put(
              metalakeName,
              new HashSet<>(List.of(userClient.loadMetalake(metalakeName).listCatalogs())));
        } catch (ForbiddenException | NoSuchMetalakeException e) {
          visible.put(metalakeName, Set.of());
        }
      }
    } catch (RESTException | GravitinoRuntimeException e) {
      throw GravitinoErrorCode.toTrinoException(e, "Failed to list catalogs for the current user");
    }
    return visible;
  }

  /**
   * Builds a client for the current caller, owned by the listing operation.
   *
   * @param identity the caller's identity and forwarded credentials
   * @return the authenticated client
   */
  protected GravitinoAdminClient createUserClient(ConnectorIdentity identity) {
    return GravitinoAuthProvider.buildForIdentity(config, identity);
  }

  /** Shuts down the catalog connector manager. */
  public void shutdown() {
    LOG.info("Gravitino CatalogConnectorManager shutdown.");
    if (catalogRegister != null) {
      catalogRegister.close();
    }

    executorService.shutdown();

    if (gravitinoClient != null) {
      gravitinoClient.close();
    }
  }

  /**
   * Retrieves the Trino catalog name for the specified metalake and catalog.
   *
   * @param metalake the name of the metalake
   * @param catalog the name of the catalog
   * @return the Trino catalog name
   */
  public String getTrinoCatalogName(String metalake, String catalog) {
    return !config.catalogNameWithMetalake()
        ? catalog
        : trinoCatalogNameHandler.getCatalogName(metalake, catalog);
  }

  /**
   * Retrieves the Trino catalog name for the specified catalog.
   *
   * @param catalog the catalog
   * @return the Trino catalog name
   */
  public String getTrinoCatalogName(GravitinoCatalog catalog) {
    return getTrinoCatalogName(catalog.getMetalake(), catalog.getName());
  }

  /**
   * Retrieves a snapshot of the registration state of every Gravitino catalog seen by the load
   * loop.
   *
   * @return the registration states
   */
  public List<CatalogRegistrationState> getCatalogRegistrationStates() {
    return List.copyOf(catalogStates.values());
  }

  /**
   * Retrieves a snapshot of the registration state of every Gravitino catalog seen by the load loop
   * that belongs to the given metalake.
   *
   * @param metalake the metalake to filter by, or null for every metalake
   * @return the registration states belonging to that metalake
   */
  public List<CatalogRegistrationState> getCatalogRegistrationStates(@Nullable String metalake) {
    if (metalake == null) {
      return getCatalogRegistrationStates();
    }
    return catalogStates.values().stream()
        .filter(state -> state.getMetalake().equals(metalake))
        .toList();
  }

  private boolean canReleaseCatalogName(Map.Entry<String, NameIdentifier> entry) {
    NameIdentifier id = entry.getValue();
    String metalake = id.namespace().level(0);
    String name = getTrinoCatalogName(metalake, id.name());
    CatalogConnectorContext live = catalogConnectors.get(name);
    if (live != null) {
      return !live.getCatalog().getMetalake().equals(metalake);
    }
    try {
      return !catalogRegister.isPersistedGravitinoCatalog(entry.getKey());
    } catch (IOException | IllegalArgumentException e) {
      // Keep filtering until a later refresh can confirm the registration is gone.
      LOG.warn("Cannot verify Trino registration for %s; retaining catalog ownership", name);
      return false;
    }
  }

  private static String stateKey(String metalake, String trinoCatalogName) {
    return metalake + "." + trinoCatalogName;
  }

  // Whether the catalog this state describes still has its connector in Trino. The connector under
  // the same Trino name may belong to another metalake, which says nothing about this catalog.
  private boolean hasLiveConnector(CatalogRegistrationState state) {
    CatalogConnectorContext live = catalogConnectors.get(state.getTrinoCatalogName());
    return live != null && live.getCatalog().getMetalake().equals(state.getMetalake());
  }

  /**
   * Checks whether the Trino server answered the last time the load loop probed it. No catalog can
   * be registered while it does not.
   *
   * @return true if the Trino server is started, false otherwise
   */
  public boolean isTrinoReachable() {
    return trinoReachable;
  }

  /**
   * Retrieves the time of the last catalog load attempt.
   *
   * @return the time in milliseconds since the epoch, 0 if the load loop never ran
   */
  public long getLastLoadAttemptTimeMs() {
    return lastLoadAttemptTimeMs;
  }

  /**
   * Retrieves the last completed load attempt's success time, error and consecutive failure count
   * as one consistent snapshot, so a caller needing more than one of those fields cannot observe a
   * combination from two different load attempts.
   *
   * @return the load outcome
   */
  public LoadOutcome getLoadOutcome() {
    return loadOutcome;
  }

  /**
   * Retrieves the last error reported by each metalake, keyed by the metalake name.
   *
   * @return the metalake errors, empty if every metalake was loaded successfully
   */
  public Map<String, String> getMetalakeErrors() {
    return loadOutcome.getMetalakeErrors();
  }

  /**
   * Describes why a catalog is not registered in Trino, for use in error messages.
   *
   * @param metalake the name of the metalake the catalog belongs to
   * @param trinoCatalogName the name the catalog would be registered under in Trino
   * @return a human readable explanation
   */
  public String describeRegistrationFailure(String metalake, String trinoCatalogName) {
    CatalogRegistrationState state = catalogStates.get(stateKey(metalake, trinoCatalogName));
    if (state != null && state.getLastError() != null) {
      return String.format("%s: %s", state.getStatus(), state.getLastError());
    }
    // Read from the published outcome rather than the live map: an attempt that stopped at the
    // reachability check touched no metalake, and quoting what an earlier one reported would
    // contradict what load_status says about the same attempt.
    String metalakeError = loadOutcome.getMetalakeErrors().get(metalake);
    if (metalakeError != null) {
      return String.format("Metalake %s could not be loaded: %s", metalake, metalakeError);
    }
    String lastLoadError = loadOutcome.lastError;
    if (lastLoadError != null) {
      return lastLoadError;
    }
    if (state != null) {
      // The catalog is registered, so the caller is looking at a change that did not take effect.
      return String.format(
          "The catalog is %s and the last load attempt did not pick up the change.",
          state.getStatus());
    }
    return "The catalog has not been loaded yet, please retry later.";
  }

  /**
   * Retrieves the set of metalakes that have been used.
   *
   * @return the set of metalakes
   */
  public Set<String> getUsedMetalakes() {
    return metalakes.keySet();
  }

  /**
   * Creates a new connector for the specified catalog name.
   *
   * @param connectorName the name of the connector
   * @param config the Gravitino configuration
   * @param context the Trino connector context
   * @return the created catalog connector context
   */
  public CatalogConnectorContext createCatalogConnectorContext(
      String connectorName, GravitinoConfig config, ConnectorContext context) {
    try {
      String catalogConfig = config.getCatalogConfig();

      GravitinoCatalog catalog = GravitinoCatalog.fromJson(catalogConfig);
      catalogIdentifiers.put(
          connectorName, NameIdentifier.of(catalog.getMetalake(), catalog.getName()));
      if (!this.config.catalogNameWithMetalake()
          && StringUtils.isNotBlank(targetMetalake)
          && !targetMetalake.equals(catalog.getMetalake())) {
        throw new TrinoException(
            GravitinoErrorCode.GRAVITINO_UNSUPPORTED_OPERATION,
            String.format(
                "Catalog %s belongs to metalake %s but this connector is configured for metalake "
                    + "%s; set gravitino.catalog-name-with-metalake=true to serve several metalakes",
                catalog.getName(), catalog.getMetalake(), targetMetalake));
      }
      GravitinoMetalake metalake =
          metalakes.computeIfAbsent(catalog.getMetalake(), this::retrieveMetalake);
      catalog = withResolvedSecrets(catalog, metalake);
      CatalogConnectorContext.Builder builder =
          catalogConnectorFactory.createCatalogConnectorContextBuilder(catalog);
      builder.withMetalake(metalake).withContext(context).withConfig(config);

      CatalogConnectorContext connectorContext = builder.build();
      String fullCatalogName = getTrinoCatalogName(catalog);
      catalogConnectors.put(fullCatalogName, connectorContext);
      LOG.info("Create connector %s successful", connectorName);
      return connectorContext;
    } catch (TrinoException e) {
      // Already carries a specific error code and message from wherever it was thrown (e.g. the
      // metalake mismatch check above, or connector instantiation failing several layers down);
      // wrapping it again here would only bury that detail under a second, less specific layer.
      LOG.error("Failed to create connector: %s%n%s", connectorName, CatalogRegister.describe(e));
      throw e;
    } catch (Exception e) {
      LOG.error("Failed to create connector: %s%n%s", connectorName, CatalogRegister.describe(e));
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_OPERATION_FAILED,
          "Failed to create connector: " + connectorName,
          e);
    }
  }

  /**
   * Loads the metalake synchronously.
   *
   * @throws Exception if the metalake fails to load
   */
  public void loadMetalakeSync() throws Exception {
    Future<?> future = executorService.submit(this::loadMetalake);
    future.get(LOAD_METALAKE_TIMEOUT, TimeUnit.SECONDS);
  }

  /**
   * Retrieves the Gravitino metalake for the specified name.
   *
   * @param metalake the name of the metalake
   * @return the Gravitino metalake
   * @throws TrinoException if the metalake is not found
   */
  public GravitinoMetalake getMetalake(String metalake) {
    return metalakes.computeIfAbsent(metalake, this::retrieveMetalake);
  }

  /**
   * Whether skip loading catalog or not
   *
   * @param catalogName catalog name
   * @return whether skip loading catalog or not
   */
  public boolean skipCatalog(String catalogName) {
    for (Pattern pattern : config.getSkipCatalogPatterns()) {
      if (pattern.matcher(catalogName).matches()) {
        LOG.debug(
            "Skip catalog %s with config `gravitino.trino.skip-catalog-patterns`.", catalogName);
        return true;
      }
    }
    return false;
  }

  /** The catalog properties as the Gravitino server reports them, secret URNs unresolved. */
  static Map<String, String> visibleProps(Catalog catalog) {
    return new HashMap<>(catalog.properties() == null ? Map.of() : catalog.properties());
  }

  /**
   * Overlays secrets and non-expiring credential info onto catalog properties.
   *
   * <p>Resolved here, on the node that is about to build the connector, rather than once at
   * registration time: the registered definition travels through a CREATE CATALOG statement that
   * Trino persists as a catalog properties file, and a secret placed in it would be readable there
   * for as long as the catalog exists. {@code getSecrets()} failures other than missing-endpoint /
   * unsupported are fatal (this connector is cached). Missing {@code /credentials} is tolerated for
   * older servers.
   */
  private GravitinoCatalog withResolvedSecrets(
      GravitinoCatalog catalog, GravitinoMetalake metalake) {
    Catalog loaded;
    try {
      loaded = metalake.loadCatalog(catalog.getName());
    } catch (Exception e) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_OPERATION_FAILED,
          String.format(
              "Failed to resolve the secrets of catalog %s in metalake %s: %s",
              catalog.getName(), catalog.getMetalake(), toErrorMessage(e)),
          e);
    }
    Map<String, String> properties = new HashMap<>(catalog.getProperties());
    try {
      Map<String, String> secrets = loaded.supportsSecrets().getSecrets();
      if (secrets != null && !secrets.isEmpty()) {
        properties.putAll(secrets);
      }
    } catch (UnsupportedOperationException | NotFoundException e) {
      // Catalog may not support secrets, or older servers lack /secrets.
      LOG.debug(
          "Skipping getSecrets for catalog %s in metalake %s: %s",
          catalog.getName(), catalog.getMetalake(), e.toString());
    } catch (Exception e) {
      // Fail-fast on RESTException and unexpected errors: this connector is cached, so continuing
      // with masked ****** properties would leave a permanently broken catalog after a transient
      // /secrets failure.
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_OPERATION_FAILED,
          String.format(
              "Failed to resolve the secrets of catalog %s in metalake %s: %s",
              catalog.getName(), catalog.getMetalake(), toErrorMessage(e)),
          e);
    }
    try {
      properties.putAll(
          CredentialInfos.nonExpiringCredentialInfo(loaded.supportsCredentials().getCredentials()));
    } catch (UnsupportedOperationException | NotFoundException e) {
      // Catalog may not support credential vending, or older servers lack /credentials.
      LOG.debug(
          "Skipping getCredentials for catalog %s in metalake %s: %s",
          catalog.getName(), catalog.getMetalake(), e.toString());
    } catch (RESTException e) {
      LOG.warn(
          "Failed to resolve getCredentials for catalog %s in metalake %s; continuing without"
              + " static credential info: %s",
          catalog.getName(), catalog.getMetalake(), e.toString());
    } catch (Exception e) {
      throw new TrinoException(
          GravitinoErrorCode.GRAVITINO_OPERATION_FAILED,
          String.format(
              "Failed to resolve the credentials of catalog %s in metalake %s: %s",
              catalog.getName(), catalog.getMetalake(), toErrorMessage(e)),
          e);
    }
    if (properties.equals(catalog.getProperties())) {
      return catalog;
    }
    return new GravitinoCatalog(
        catalog.getMetalake(),
        catalog.getProvider(),
        catalog.getName(),
        properties,
        catalog.getLastModifiedTime());
  }

  public interface TrinoCatalogNameHandler {
    String getCatalogName(String metalake, String catalog);
  }

  /**
   * Immutable snapshot of the outcome of the last completed load attempt.
   *
   * <p>Everything a load attempt concluded travels together, so that a row built from it cannot
   * combine facts from two different attempts, e.g. no error next to the metalake that produced
   * one. The time of the last attempt is deliberately not part of it: it says when the loop last
   * ran rather than what it concluded, and freezing it until an attempt completes would hide a loop
   * that hangs half way.
   */
  public static final class LoadOutcome {
    private final boolean trinoReachable;
    private final long lastSuccessTimeMs;
    private final String lastError;
    private final long consecutiveFailures;
    private final Map<String, String> metalakeErrors;

    /**
     * Constructs a new LoadOutcome.
     *
     * @param trinoReachable whether the Trino server answered during the attempt
     * @param lastSuccessTimeMs the time of the last successful load, 0 if never successful
     * @param lastError the error that made the last load fail, null if it succeeded
     * @param consecutiveFailures the number of consecutive failed loads, 0 if the last succeeded
     * @param metalakeErrors the error each metalake reported, empty if none did
     */
    public LoadOutcome(
        boolean trinoReachable,
        long lastSuccessTimeMs,
        String lastError,
        long consecutiveFailures,
        Map<String, String> metalakeErrors) {
      this.trinoReachable = trinoReachable;
      this.lastSuccessTimeMs = lastSuccessTimeMs;
      this.lastError = lastError;
      this.consecutiveFailures = consecutiveFailures;
      this.metalakeErrors = Map.copyOf(metalakeErrors);
    }

    /**
     * Whether the Trino server answered during the attempt.
     *
     * @return true if the load loop reached the Trino server
     */
    public boolean isTrinoReachable() {
      return trinoReachable;
    }

    /**
     * Retrieves the error each metalake reported during the attempt.
     *
     * @return the errors keyed by metalake name, empty if none failed
     */
    public Map<String, String> getMetalakeErrors() {
      return metalakeErrors;
    }

    /**
     * Retrieves the time of the last successful catalog load.
     *
     * @return the time in milliseconds since the epoch, 0 if the load loop never succeeded
     */
    public long getLastSuccessTimeMs() {
      return lastSuccessTimeMs;
    }

    /**
     * Retrieves the error that made the last catalog load fail.
     *
     * @return the error message, null if the last load succeeded
     */
    @Nullable
    public String getLastError() {
      return lastError;
    }

    /**
     * Retrieves the number of consecutive failed catalog loads.
     *
     * @return the failure count, 0 if the last load succeeded
     */
    public long getConsecutiveFailures() {
      return consecutiveFailures;
    }
  }
}

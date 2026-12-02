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
package org.apache.gravitino.lance;

import static org.apache.gravitino.lance.common.config.LanceConfig.NAMESPACE_BACKEND;
import static org.apache.gravitino.lance.service.authorization.LanceRESTAuthInterceptionService.METALAKE_BINDING;

import java.lang.reflect.Constructor;
import java.util.HashMap;
import java.util.Map;
import javax.inject.Singleton;
import javax.servlet.Servlet;
import org.apache.gravitino.Configs;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.auxiliary.GravitinoAuxiliaryService;
import org.apache.gravitino.lance.common.config.LanceConfig;
import org.apache.gravitino.lance.common.ops.LanceNamespaceBackend;
import org.apache.gravitino.lance.common.ops.NamespaceWrapper;
import org.apache.gravitino.lance.service.LanceExceptionMapper;
import org.apache.gravitino.lance.service.LanceHealthCheckPathMatcher;
import org.apache.gravitino.lance.service.LanceRequestBodyReaderInterceptor;
import org.apache.gravitino.lance.service.LanceServiceIdentityFilter;
import org.apache.gravitino.lance.service.authorization.LanceAuthorizationMetadataFilter;
import org.apache.gravitino.lance.service.authorization.LanceAuthorizationTableLocationAuthorizer;
import org.apache.gravitino.lance.service.authorization.LanceRESTAuthInterceptionService;
import org.apache.gravitino.listener.EventBus;
import org.apache.gravitino.listener.api.event.EventSource;
import org.apache.gravitino.metrics.MetricsSystem;
import org.apache.gravitino.metrics.source.MetricsSource;
import org.apache.gravitino.server.web.ClientAddressResolver;
import org.apache.gravitino.server.web.HealthAliasServlet;
import org.apache.gravitino.server.web.HttpAuditFilter;
import org.apache.gravitino.server.web.HttpServerMetricsSource;
import org.apache.gravitino.server.web.JettyServer;
import org.apache.gravitino.server.web.JettyServerConfig;
import org.apache.gravitino.server.web.OutOfMemoryErrorListener;
import org.apache.gravitino.server.web.RequestContextFilter;
import org.glassfish.hk2.api.InterceptionService;
import org.glassfish.hk2.utilities.binding.AbstractBinder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Thin REST service shell for Lance metadata. */
public class LanceRESTService implements GravitinoAuxiliaryService {

  private static final Logger LOG = LoggerFactory.getLogger(LanceRESTService.class);

  public static final String SERVICE_NAME = "lance-rest";
  public static final String LANCE_SPEC = "/lance/*";

  private static final String LANCE_REST_SPEC_PACKAGE = "org.apache.gravitino.lance.service.rest";

  private JettyServer server;
  private NamespaceWrapper lanceNamespace;

  @Override
  public String shortName() {
    return SERVICE_NAME;
  }

  @Override
  public void serviceInit(Map<String, String> properties, boolean auxMode) {
    LanceConfig lanceConfig = new LanceConfig(new HashMap<>(properties));
    JettyServerConfig serverConfig =
        JettyServerConfig.fromServiceConfig(lanceConfig, LanceConfig.LANCE_CONFIG_PREFIX);
    LanceExceptionMapper.setIncludeErrorStackTrace(serverConfig.isIncludeErrorStackTrace());

    server = new LanceJettyServer();
    // Get MetricsSystem and EventBus from GravitinoEnv once at init time.
    MetricsSystem metricsSystem = GravitinoEnv.getInstance().metricsSystem();
    EventBus eventBus = GravitinoEnv.getInstance().eventBus();
    server.initialize(serverConfig, SERVICE_NAME, false);
    boolean metricsEnabled = shouldEnableMetrics(auxMode, lanceConfig);
    if (metricsEnabled) {
      server.addMetricsServlets(metricsSystem);
    }

    this.lanceNamespace = loadNamespaceImpl(lanceConfig, auxMode);

    // Metadata authorization relies on the Gravitino authorizer running in the same process, so it
    // is only applied when Lance REST is an auxiliary service of the Gravitino server.
    // The Gravitino configuration is only available in auxiliary mode, so it is read behind the
    // mode check.
    boolean authorizationEnabled =
        auxMode && GravitinoEnv.getInstance().config().get(Configs.ENABLE_AUTHORIZATION);
    boolean enableMetadataAuthorization =
        authorizationEnabled && lanceConfig.isGravitinoMetalakeConfigured();
    String metalakeName = lanceConfig.getGravitinoMetalake();
    if (authorizationEnabled && !enableMetadataAuthorization) {
      // A missing metalake makes the Lance backend unusable, but it should not prevent the main
      // Gravitino server from starting. The backend reports the missing setting when it is used.
      LOG.warn("Lance REST metadata authorization is disabled because no metalake is configured");
    }
    if (enableMetadataAuthorization) {
      lanceNamespace.setMetadataFilter(new LanceAuthorizationMetadataFilter(metalakeName));
      lanceNamespace.setTableLocationAuthorizer(
          new LanceAuthorizationTableLocationAuthorizer(metalakeName));
    }

    ResourceConfig resourceConfig = new ResourceConfig();
    resourceConfig.register(JacksonFeature.withoutExceptionMappers());
    resourceConfig.register(LanceRequestBodyReaderInterceptor.class);
    resourceConfig.packages(LANCE_REST_SPEC_PACKAGE);
    resourceConfig.register(LanceExceptionMapper.class);
    resourceConfig.register(new OutOfMemoryErrorListener());
    resourceConfig.register(
        new AbstractBinder() {
          @Override
          protected void configure() {
            if (enableMetadataAuthorization) {
              // Pass the metalake through HK2 constructor injection so authorization code does not
              // need mutable process-wide state.
              bind(metalakeName).to(String.class).named(METALAKE_BINDING);
              bind(LanceRESTAuthInterceptionService.class)
                  .to(InterceptionService.class)
                  .in(Singleton.class);
            }
            bind(lanceNamespace).to(NamespaceWrapper.class).ranked(1);
          }
        });

    // Register metrics with shared MetricsSystem
    HttpServerMetricsSource httpServerMetricsSource =
        new HttpServerMetricsSource(
            MetricsSource.LANCE_REST_SERVER_METRIC_NAME, resourceConfig, server);
    metricsSystem.register(httpServerMetricsSource);

    Servlet container = new ServletContainer(resourceConfig);
    server.addServlet(container, LANCE_SPEC);
    // Registered before HttpAuditFilter so audit events dispatched during this request carry the
    // request's query parameters and remote address, exactly as on the main server.
    ClientAddressResolver clientAddressResolver = serverConfig.getClientAddressResolver();
    server.addFilter(
        new RequestContextFilter(
            eventBus, clientAddressResolver, serverConfig.getRequestHeaderCapture()),
        LANCE_SPEC);
    server.addFilter(createHttpAuditFilter(eventBus, clientAddressResolver), LANCE_SPEC);
    if (metricsEnabled) {
      for (String pathSpec : JettyServer.METRICS_PATH_SPECS) {
        server.addFilter(
            new RequestContextFilter(
                eventBus, clientAddressResolver, serverConfig.getRequestHeaderCapture()),
            pathSpec);
        server.addFilter(createHttpAuditFilter(eventBus, clientAddressResolver), pathSpec);
      }
    }
    server.addSystemFilters(LANCE_SPEC);
    if (auxMode) {
      server.addFilter(
          new LanceServiceIdentityFilter(lanceConfig.get(LanceConfig.GRAVITINO_SIMPLE_USERNAME)),
          LANCE_SPEC);
    }

    // Root-level aliases for health checks to improve compatibility with various monitoring
    // systems that expect a /health endpoint.
    // HealthAliasServlet forwards every request into /lance/health*, which LANCE_SPEC already
    // covers via the servlet container's FORWARD dispatcher type, so binding the filter again
    // here would double-log every probe.
    server.addServlet(new HealthAliasServlet("/lance"), "/health/*");
    server.addServlet(new HealthAliasServlet("/lance"), "/health.html");

    if (metricsEnabled) {
      server.addCustomFilters(
          LANCE_SPEC, JettyServer.METRICS_PATH_SPECS.get(0), JettyServer.METRICS_PATH_SPECS.get(1));
    } else {
      server.addCustomFilters(LANCE_SPEC);
    }

    LOG.info(
        "Initialized Lance REST service for backend {} in {} mode, metadata authorization {}",
        lanceConfig.getNamespaceBackend(),
        auxMode ? "auxiliary" : "standalone",
        enableMetadataAuthorization ? "enabled" : "disabled");
  }

  static boolean shouldEnableMetrics(boolean auxiliaryMode, LanceConfig lanceConfig) {
    return !auxiliaryMode && lanceConfig.get(LanceConfig.METRICS_ENABLED);
  }

  @Override
  public void serviceStart() {
    if (server != null) {
      server.start();
      LOG.info("Lance REST service started");
    }
  }

  @Override
  public void serviceStop() throws Exception {
    if (server != null) {
      server.stop();
      LOG.info("Lance REST service stopped");
    }
    if (lanceNamespace != null) {
      lanceNamespace.close();
    }
  }

  public void join() {
    if (server != null) {
      server.join();
    }
  }

  private NamespaceWrapper loadNamespaceImpl(LanceConfig lanceConfig, boolean auxMode) {
    String backendType = lanceConfig.get(NAMESPACE_BACKEND);
    LanceNamespaceBackend lanceNamespaceBackend = LanceNamespaceBackend.fromType(backendType);

    try {
      Constructor<? extends NamespaceWrapper> constructor =
          lanceNamespaceBackend.getWrapperClass().getConstructor(LanceConfig.class, boolean.class);

      return constructor.newInstance(lanceConfig, auxMode);
    } catch (Exception e) {
      LOG.error("Error loading namespace implementation for backend type: {}", backendType, e);
      throw new RuntimeException("Failed to load namespace implementation", e);
    }
  }

  private static HttpAuditFilter createHttpAuditFilter(
      EventBus eventBus, ClientAddressResolver clientAddressResolver) {
    return new HttpAuditFilter(
        eventBus,
        EventSource.GRAVITINO_LANCE_REST_SERVER,
        new LanceHealthCheckPathMatcher(),
        clientAddressResolver);
  }
}

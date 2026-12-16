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
package org.apache.gravitino.server;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import javax.inject.Singleton;
import javax.servlet.Servlet;
import org.apache.gravitino.Configs;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.catalog.CatalogDispatcher;
import org.apache.gravitino.catalog.FilesetDispatcher;
import org.apache.gravitino.catalog.FunctionDispatcher;
import org.apache.gravitino.catalog.ModelDispatcher;
import org.apache.gravitino.catalog.PartitionDispatcher;
import org.apache.gravitino.catalog.SchemaDispatcher;
import org.apache.gravitino.catalog.SemanticModelDispatcher;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.TopicDispatcher;
import org.apache.gravitino.catalog.ViewDispatcher;
import org.apache.gravitino.credential.CredentialOperationDispatcher;
import org.apache.gravitino.domain.DomainDispatcher;
import org.apache.gravitino.glossary.GlossaryTermViews;
import org.apache.gravitino.job.JobOperationDispatcher;
import org.apache.gravitino.kb.ArticleManager;
import org.apache.gravitino.lineage.LineageConfig;
import org.apache.gravitino.lineage.LineageDispatcher;
import org.apache.gravitino.lineage.LineageService;
import org.apache.gravitino.listener.api.event.EventSource;
import org.apache.gravitino.metalake.MetalakeDispatcher;
import org.apache.gravitino.metrics.MetricsSystem;
import org.apache.gravitino.metrics.source.MetricsSource;
import org.apache.gravitino.ontology.OntologyDispatcher;
import org.apache.gravitino.policy.PolicyDispatcher;
import org.apache.gravitino.secret.SecretPropertyOperationDispatcher;
import org.apache.gravitino.secret.SecretProviderRegistry;
import org.apache.gravitino.server.authentication.ServerAuthenticator;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.web.ClientAddressResolver;
import org.apache.gravitino.server.web.ConfigServlet;
import org.apache.gravitino.server.web.HealthAliasServlet;
import org.apache.gravitino.server.web.HealthCheckPathMatcher;
import org.apache.gravitino.server.web.HttpAuditFilter;
import org.apache.gravitino.server.web.HttpServerMetricsSource;
import org.apache.gravitino.server.web.JettyServer;
import org.apache.gravitino.server.web.JettyServerConfig;
import org.apache.gravitino.server.web.ObjectMapperProvider;
import org.apache.gravitino.server.web.OutOfMemoryErrorListener;
import org.apache.gravitino.server.web.RequestContextFilter;
import org.apache.gravitino.server.web.VersioningFilter;
import org.apache.gravitino.server.web.filter.AccessControlNotAllowedFilter;
import org.apache.gravitino.server.web.filter.GravitinoInterceptionService;
import org.apache.gravitino.server.web.mapper.ErrorExceptionMapper;
import org.apache.gravitino.server.web.mapper.JsonMappingExceptionMapper;
import org.apache.gravitino.server.web.mapper.JsonParseExceptionMapper;
import org.apache.gravitino.server.web.mapper.JsonProcessingExceptionMapper;
import org.apache.gravitino.server.web.mapper.NotFoundExceptionMapper;
import org.apache.gravitino.server.web.mapper.ParamExceptionMapper;
import org.apache.gravitino.server.web.mapper.WebApplicationExceptionMapper;
import org.apache.gravitino.server.web.rest.SemanticModelSourceValidator;
import org.apache.gravitino.server.web.ui.WebUIFilter;
import org.apache.gravitino.stats.StatisticDispatcher;
import org.apache.gravitino.tag.TagDispatcher;
import org.glassfish.hk2.api.InterceptionService;
import org.glassfish.hk2.utilities.binding.AbstractBinder;
import org.glassfish.jersey.CommonProperties;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GravitinoServer extends ResourceConfig {

  private static final Logger LOG = LoggerFactory.getLogger(GravitinoServer.class);

  private static final String API_ANY_PATH = "/api/*";

  // Servlets mounted outside API_ANY_PATH that still need request-context tracking and
  // audit-on-failure coverage. VersioningFilter is intentionally not applied to these: it
  // negotiates Gravitino's "application/vnd.gravitino.vN+json" media type for the Jersey-managed
  // REST surface, and none of these servlets are part of it or read that header. /metrics and
  // /prometheus/metrics are registered directly on JettyServer's servlet context, outside the
  // Jersey-managed REST surface. See GH-12760.
  private static final ImmutableList<String> ROOT_MOUNTED_PATHS =
      ImmutableList.<String>builder()
          .add("/configs")
          .addAll(JettyServer.METRICS_PATH_SPECS)
          .build();

  public static final String CONF_FILE = "gravitino.conf";

  public static final String WEBSERVER_CONF_PREFIX = "gravitino.server.webserver.";

  public static final String SERVER_NAME = "Gravitino-webserver";

  private final ServerConfig serverConfig;

  private final JettyServer server;

  private final GravitinoEnv gravitinoEnv;

  private final LineageService lineageService;

  private final AtomicBoolean isStopped = new AtomicBoolean(false);

  public GravitinoServer(ServerConfig config, GravitinoEnv gravitinoEnv) {
    this.serverConfig = config;
    this.server = new JettyServer();
    this.gravitinoEnv = gravitinoEnv;
    this.lineageService = new LineageService();
  }

  public void initialize() {
    gravitinoEnv.initializeFullComponents(serverConfig);

    JettyServerConfig jettyServerConfig =
        JettyServerConfig.fromConfig(serverConfig, WEBSERVER_CONF_PREFIX);
    server.initialize(jettyServerConfig, SERVER_NAME);
    server.addMetricsServlets(gravitinoEnv.metricsSystem());

    ServerAuthenticator.getInstance().initialize(serverConfig);

    GravitinoAuthorizerProvider.getInstance().initialize(serverConfig);

    lineageService.initialize(
        new LineageConfig(serverConfig.getConfigsWithPrefix(LineageConfig.LINEAGE_CONFIG_PREFIX)));

    // initialize Jersey REST API resources.
    initializeRestApi(jettyServerConfig);
  }

  public ServerConfig serverConfig() {
    return serverConfig;
  }

  private void initializeRestApi(JettyServerConfig jettyServerConfig) {
    HashSet<String> restApiPackagesSet = new HashSet<>();
    restApiPackagesSet.add("org.apache.gravitino.server.web.rest");
    restApiPackagesSet.addAll(serverConfig.get(Configs.REST_API_EXTENSION_PACKAGES));
    restApiPackagesSet.addAll(lineageService.getRESTPackages());
    packages(restApiPackagesSet.toArray(new String[0]));

    boolean enableAuthorization = serverConfig.get(Configs.ENABLE_AUTHORIZATION);
    register(
        new AbstractBinder() {
          @Override
          protected void configure() {
            if (serverConfig.get(Configs.ENABLE_AUTHORIZATION)) {
              bind(GravitinoInterceptionService.class)
                  .to(InterceptionService.class)
                  .in(Singleton.class);
            }
            bind(gravitinoEnv.metalakeDispatcher()).to(MetalakeDispatcher.class).ranked(1);
            bind(gravitinoEnv.catalogDispatcher()).to(CatalogDispatcher.class).ranked(1);
            bind(gravitinoEnv.schemaDispatcher()).to(SchemaDispatcher.class).ranked(1);
            bindAsContract(SemanticModelSourceValidator.class);
            bind(gravitinoEnv.tableDispatcher()).to(TableDispatcher.class).ranked(1);
            bind(gravitinoEnv.viewDispatcher()).to(ViewDispatcher.class).ranked(1);
            bind(gravitinoEnv.partitionDispatcher()).to(PartitionDispatcher.class).ranked(1);
            bind(gravitinoEnv.filesetDispatcher()).to(FilesetDispatcher.class).ranked(1);
            bind(gravitinoEnv.topicDispatcher()).to(TopicDispatcher.class).ranked(1);
            bind(gravitinoEnv.tagDispatcher()).to(TagDispatcher.class).ranked(1);
            bind(gravitinoEnv.articleManager()).to(ArticleManager.class).ranked(1);
            bind(new GlossaryTermViews(gravitinoEnv.glossaryManager()))
                .to(GlossaryTermViews.class)
                .ranked(1);
            bind(gravitinoEnv.domainDispatcher()).to(DomainDispatcher.class).ranked(1);
            bind(gravitinoEnv.policyDispatcher()).to(PolicyDispatcher.class).ranked(1);
            bind(gravitinoEnv.credentialOperationDispatcher())
                .to(CredentialOperationDispatcher.class)
                .ranked(1);
            bind(gravitinoEnv.secretPropertyOperationDispatcher())
                .to(SecretPropertyOperationDispatcher.class)
                .ranked(1);
            bind(gravitinoEnv.secretProviderRegistry()).to(SecretProviderRegistry.class).ranked(1);
            bind(gravitinoEnv.modelDispatcher()).to(ModelDispatcher.class).ranked(1);
            bind(gravitinoEnv.functionDispatcher()).to(FunctionDispatcher.class).ranked(1);
            bind(new OntologyDispatcher(gravitinoEnv)).to(OntologyDispatcher.class).ranked(1);
            bind(gravitinoEnv.semanticModelDispatcher())
                .to(SemanticModelDispatcher.class)
                .ranked(1);
            bind(lineageService).to(LineageDispatcher.class).ranked(1);
            bind(gravitinoEnv.jobOperationDispatcher()).to(JobOperationDispatcher.class).ranked(1);
            bind(gravitinoEnv.statisticDispatcher()).to(StatisticDispatcher.class).ranked(1);
          }
        });
    register(JsonProcessingExceptionMapper.class);
    register(new OutOfMemoryErrorListener());
    register(ErrorExceptionMapper.class);
    register(JsonParseExceptionMapper.class);
    register(JsonMappingExceptionMapper.class);
    register(ParamExceptionMapper.class);
    register(NotFoundExceptionMapper.class);
    register(WebApplicationExceptionMapper.class);
    register(new ObjectMapperProvider(jettyServerConfig.isIncludeErrorStackTrace()))
        .register(JacksonFeature.class);
    property(CommonProperties.JSON_JACKSON_DISABLED_MODULES, "DefaultScalaModule");

    if (!enableAuthorization) {
      register(AccessControlNotAllowedFilter.class);
    }

    HttpServerMetricsSource httpServerMetricsSource =
        new HttpServerMetricsSource(MetricsSource.GRAVITINO_SERVER_METRIC_NAME, this, server);
    MetricsSystem metricsSystem = GravitinoEnv.getInstance().metricsSystem();
    metricsSystem.register(httpServerMetricsSource);

    Servlet servlet = new ServletContainer(this);
    server.addServlet(servlet, API_ANY_PATH);
    Servlet configServlet = new ConfigServlet(serverConfig);
    server.addServlet(configServlet, "/configs");

    // Root-level aliases for enterprise GTMs that require probes at well-known root paths.
    // Forwards /health, /health/live, /health/ready, and /health.html to the canonical
    // /api/health/* endpoints. Not part of ROOT_MOUNTED_PATHS below: HealthAliasServlet forwards
    // every request into /api/health*, which API_ANY_PATH already covers via the servlet
    // container's FORWARD dispatcher type, so binding the filters again here would double-log
    // every probe.
    server.addServlet(new HealthAliasServlet(), "/health/*");
    server.addServlet(new HealthAliasServlet(), "/health.html");

    // API_ANY_PATH keeps its original, unabridged filter set: this is the only pathspec that is
    // part of the Jersey-managed REST surface, so it's the only one VersioningFilter applies to.
    ClientAddressResolver clientAddressResolver = jettyServerConfig.getClientAddressResolver();
    server.addFilter(
        new RequestContextFilter(
            gravitinoEnv.eventBus(),
            clientAddressResolver,
            jettyServerConfig.getRequestHeaderCapture()),
        API_ANY_PATH);
    server.addFilter(createHttpAuditFilter(clientAddressResolver), API_ANY_PATH);
    server.addFilter(
        new VersioningFilter(jettyServerConfig.isIncludeErrorStackTrace()), API_ANY_PATH);

    // GH-12760: servlets mounted outside API_ANY_PATH used to receive none of the filters below
    // (no request-context tracking, no audit-on-failure, no custom filters), with nothing in the
    // build catching it. Every pathSpec a servlet is registered under above must appear in
    // ROOT_MOUNTED_PATHS, unless it forwards into an already-covered path (see HealthAliasServlet
    // above) or is added to the exemption list documented on
    // TestGravitinoServer#testEveryServletPathIsCoveredByAuditFilter. RequestContextFilter is
    // given gravitinoEnv.eventBus() here too (not just API_ANY_PATH) so query-parameter capture
    // (see RequestContextFilter's class doc) applies uniformly, not only to the REST API.
    for (String pathSpec : ROOT_MOUNTED_PATHS) {
      server.addFilter(
          new RequestContextFilter(
              gravitinoEnv.eventBus(),
              clientAddressResolver,
              jettyServerConfig.getRequestHeaderCapture()),
          pathSpec);
      server.addFilter(createHttpAuditFilter(clientAddressResolver), pathSpec);
    }

    // Custom filters are registered once, across every filtered path in a single call, so a
    // filter whose init() isn't safe to run more than once per JVM only runs it once rather than
    // once per pathSpec.
    List<String> customFilterPaths = new ArrayList<>(ROOT_MOUNTED_PATHS);
    customFilterPaths.add(API_ANY_PATH);
    server.addCustomFilters(customFilterPaths.toArray(new String[0]));

    // Only API_ANY_PATH requires authentication today. /configs must stay open for the Web UI's
    // pre-login OAuth bootstrap (see docs/gravitino-server-config.md). Secret provider discovery
    // lives under /api/metalakes/{metalake}/secrets/providers (see GH-12921).
    server.addSystemFilters(API_ANY_PATH);
    if (server.isWebUiEnabled()) {
      server.addFilter(new WebUIFilter(), "/"); // Redirect to the /ui/index html page.
      server.addFilter(new WebUIFilter(), "/ui/*"); // Redirect to the static html file.
    }
  }

  private HttpAuditFilter createHttpAuditFilter(ClientAddressResolver clientAddressResolver) {
    return new HttpAuditFilter(
        gravitinoEnv.eventBus(),
        EventSource.GRAVITINO_SERVER,
        new HealthCheckPathMatcher(),
        clientAddressResolver);
  }

  public void start() throws Exception {
    gravitinoEnv.start();
    server.start();
  }

  public void join() {
    server.join();
  }

  public void stop() throws IOException {
    // Stop the web server first: it waits for in-flight requests, which still need the authorizer.
    server.stop();
    GravitinoAuthorizerProvider.getInstance().close();
    gravitinoEnv.shutdown();
    if (lineageService != null) {
      lineageService.close();
    }
  }

  void gracefulStop() throws IOException {
    if (!isStopped.compareAndSet(false, true)) {
      return;
    }
    stop();
  }

  /**
   * Resolves the configuration file path from the command-line arguments.
   *
   * @param args The command-line arguments.
   * @param testEnv The value of the GRAVITINO_TEST environment variable, or null if unset.
   * @return The configuration file path, or an empty string to load the default configuration.
   */
  @VisibleForTesting
  static String resolveConfPath(String[] args, @Nullable String testEnv) {
    return testEnv == null || args == null || args.length == 0 ? "" : args[0];
  }

  public static void main(String[] args) {
    LOG.info("Starting Gravitino Server");
    String confPath = resolveConfPath(args, System.getenv("GRAVITINO_TEST"));
    ServerConfig serverConfig = loadConfig(confPath);
    GravitinoServer server = new GravitinoServer(serverConfig, GravitinoEnv.getInstance());

    try {
      server.initialize();
      // Instantiates GravitinoServer
      server.start();
    } catch (Exception e) {
      LOG.error("Error while running jettyServer", e);
      System.exit(-1);
    }
    LOG.info("Done, Gravitino server started.");

    ServerShutdownWaiter shutdownWaiter = new ServerShutdownWaiter();
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  try {
                    // Keep the JVM alive until the main thread has stopped the server. If it has
                    // not done so in time, stop the server here.
                    if (!shutdownWaiter.awaitStopped(
                        server.serverConfig.get(ServerConfig.SERVER_SHUTDOWN_TIMEOUT))) {
                      server.gracefulStop();
                    }
                  } catch (Exception e) {
                    LOG.error("Error while running clean-up tasks in shutdown hook", e);
                  }
                }));

    server.join();

    LOG.info("Shutting down Gravitino Server ... ");
    try {
      server.gracefulStop();
      LOG.info("Gravitino Server has shut down.");
    } catch (Exception e) {
      LOG.error("Error while stopping Gravitino Server", e);
    } finally {
      shutdownWaiter.markStopped();
    }
  }

  static ServerConfig loadConfig(String confPath) {
    ServerConfig serverConfig = new ServerConfig();
    try {
      if (confPath.isEmpty()) {
        // Load default conf
        serverConfig.loadFromFile(CONF_FILE);
      } else {
        Properties properties = serverConfig.loadPropertiesFromFile(new File(confPath));
        serverConfig.loadFromProperties(properties);
      }
    } catch (Exception exception) {
      throw new IllegalArgumentException("Failed to load conf from file " + confPath, exception);
    }
    return serverConfig;
  }
}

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
package org.apache.gravitino.authorization.ranger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.sun.jersey.api.client.ClientHandlerException;
import com.sun.jersey.api.client.ClientResponse;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.Role;
import org.apache.gravitino.authorization.RoleChange;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.apache.gravitino.authorization.common.RangerAuthorizationProperties;
import org.apache.gravitino.authorization.ranger.reference.VXGroup;
import org.apache.gravitino.authorization.ranger.reference.VXGroupList;
import org.apache.gravitino.authorization.ranger.reference.VXUser;
import org.apache.gravitino.authorization.ranger.reference.VXUserList;
import org.apache.gravitino.connector.authorization.BaseAuthorization;
import org.apache.gravitino.exceptions.AuthorizationPluginException;
import org.apache.ranger.RangerServiceException;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

/** Exercises {@link RangerClientExtension} over HTTP against a stub Ranger Admin. */
public class TestRangerClientExtension {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  // The stub server and the client use the same IPv4 address, also when IPv6 is preferred.
  private static final String LOOPBACK = "127.0.0.1";
  private static final String SERVICE_PATH = "/service/public/v2/api/service";
  private static final String SERVICE_LOOKUP = SERVICE_PATH + "/name/hive-service";
  private static final String POLICY_LIST = SERVICE_PATH + "/hive-service/policy";
  private static final String DEFAULT_DB_POLICY = "default database tables columns";
  private static final String SERVICE = "{\"name\":\"hive-service\",\"type\":\"hive\"}";
  private static final String DUPLICATE = "Duplicate entry 'hive-service' for key 'X_service_name'";

  private final List<String> requests = new CopyOnWriteArrayList<>();
  private final Map<String, String> requestBodies = new ConcurrentHashMap<>();
  private HttpServer server;
  private RangerClientExtension client;

  @BeforeEach
  public void setUp() throws IOException {
    server = HttpServer.create(new InetSocketAddress(LOOPBACK, 0), 0);
    server.createContext(
        "/service/xusers/users/external",
        exchange -> respond(exchange, 200, userJson(7L, readBody(exchange))));
    server.createContext(
        "/service/xusers/users",
        exchange -> {
          if ("DELETE".equals(exchange.getRequestMethod())) {
            respond(exchange, 204, null);
          } else {
            respond(
                exchange,
                200,
                "{\"startIndex\":0,\"pageSize\":200,\"totalCount\":1,\"resultSize\":1,"
                    + "\"sortType\":\"asc\",\"sortBy\":\"id\",\"vXUsers\":["
                    + userJson(7L, "{\"name\":\"user1\"}")
                    + "]}");
          }
        });
    server.createContext(
        "/service/xusers/groups",
        exchange -> {
          String method = exchange.getRequestMethod();
          if ("DELETE".equals(method)) {
            respond(exchange, 204, null);
          } else if ("POST".equals(method)) {
            readBody(exchange);
            respond(exchange, 200, "{\"id\":3,\"name\":\"group1\",\"groupSource\":0,\"x\":1}");
          } else {
            respond(
                exchange,
                200,
                "{\"totalCount\":1,\"vXGroups\":[{\"id\":3,\"name\":\"group1\",\"x\":1}]}");
          }
        });
    server.createContext(
        "/service/public/v2/api/service/name/",
        exchange -> respond(exchange, 404, "{\"statusCode\":1,\"msgDesc\":\"not found\"}"));
    server.createContext(
        "/service/public/v2/api/policy",
        exchange -> {
          readBody(exchange);
          respond(exchange, 200, "{\"id\":11,\"name\":\"p1\",\"createTime\":1714557600000}");
        });
    server.start();

    String url = "http://" + LOOPBACK + ":" + server.getAddress().getPort();
    client = new RangerClientExtension(url, "simple", "admin", "password");
  }

  @AfterEach
  public void tearDown() {
    if (server != null) {
      server.stop(0);
    }
  }

  @Test
  public void testUserApis() throws Exception {
    Assertions.assertTrue(
        client.createUser(VXUser.builder().withName("user1").withDescription("d").build()));
    JsonNode body = MAPPER.readTree(requestBodies.get("POST /service/xusers/users/external"));
    Assertions.assertEquals("user1", body.get("name").asText());
    Assertions.assertEquals("d", body.get("description").asText());
    Assertions.assertTrue(body.has("password"));
    Assertions.assertFalse(body.has("id"));

    VXUserList users = client.searchUser(ImmutableMap.of("name", "user1"));
    Assertions.assertEquals(1, users.getListSize());
    Assertions.assertEquals(7L, users.getList().get(0).getId());
    Assertions.assertTrue(requests.contains("GET /service/xusers/users?name=user1"));

    Assertions.assertTrue(client.deleteUser(7L));
    Assertions.assertTrue(requests.contains("DELETE /service/xusers/users/7?forceDelete=true"));
  }

  @Test
  public void testGroupApis() {
    Assertions.assertTrue(client.createGroup(VXGroup.builder().withName("group1").build()));

    VXGroupList groups = client.searchGroup(ImmutableMap.of("name", "group1"));
    Assertions.assertEquals(1, groups.getListSize());
    Assertions.assertEquals(3L, groups.getList().get(0).getId());

    Assertions.assertTrue(client.deleteGroup(3L));
    Assertions.assertTrue(requests.contains("DELETE /service/xusers/groups/3?forceDelete=true"));
  }

  @Test
  public void testPolicyRequestsOmitServerManagedTimes() throws Exception {
    Date createTime = Date.from(Instant.ofEpochMilli(1714557600000L));
    Date updateTime = Date.from(Instant.ofEpochMilli(1714557601000L));
    RangerPolicy policy = new RangerPolicy();
    policy.setId(11L);
    policy.setName("p1");
    policy.setResource("database", new RangerPolicy.RangerPolicyResource("db1"));
    policy.setCreateTime(createTime);
    policy.setUpdateTime(updateTime);

    RangerPolicy updated = client.updatePolicy(11L, policy);
    RangerPolicy created = client.createPolicy(policy);

    for (String request :
        ImmutableList.of(
            "PUT /service/public/v2/api/policy/11", "POST /service/public/v2/api/policy")) {
      JsonNode body = MAPPER.readTree(requestBodies.get(request));
      Assertions.assertEquals("p1", body.get("name").asText(), request);
      Assertions.assertTrue(body.has("resources"), request);
      Assertions.assertFalse(body.has("createTime"), request);
      Assertions.assertFalse(body.has("updateTime"), request);
    }
    // The caller's policy keeps its values, and responses are parsed as before.
    Assertions.assertEquals(createTime, policy.getCreateTime());
    Assertions.assertEquals(updateTime, policy.getUpdateTime());
    Assertions.assertEquals(createTime, updated.getCreateTime());
    Assertions.assertEquals(11L, created.getId());
  }

  /** Non-JSON responses are contextualized without changing service-not-found errors. */
  @Test
  public void testNonJsonServiceResponseIsActionable() throws Exception {
    for (int status : new int[] {200, 404}) {
      server.removeContext("/service/public/v2/api/service/name/");
      server.createContext(
          "/service/public/v2/api/service/name/",
          exchange -> {
            byte[] body = "upstream unavailable".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain");
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
              out.write(body);
            }
          });
      if (status == 200) {
        AuthorizationPluginException error =
            Assertions.assertThrows(
                AuthorizationPluginException.class, () -> client.getService("hive-service"));
        Assertions.assertTrue(error.getMessage().contains("hive-service"));
        Assertions.assertTrue(error.getMessage().contains("must return JSON"));
        Assertions.assertInstanceOf(ClientHandlerException.class, error.getCause());
      } else {
        RangerServiceException error =
            Assertions.assertThrows(
                RangerServiceException.class, () -> client.getService("hive-service"));
        Assertions.assertEquals(status, error.getStatus().getStatusCode());
        Assertions.assertTrue(error.getMessage().contains("upstream unavailable"));
      }
    }
  }

  @Test
  public void testServiceNotFoundStatus() {
    RangerServiceException e =
        Assertions.assertThrows(RangerServiceException.class, () -> client.getService("absent"));
    Assertions.assertEquals(ClientResponse.Status.NOT_FOUND, e.getStatus());
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "409 | Conflict",
        "400 | " + DUPLICATE,
        "400 | Validation failure: error code[1007], reason[Duplicate service name: name=[hive-service]], field[name]"
      })
  void testConcurrentServiceCreation(int status, String message) {
    stubServiceCreation(status, message, 200, "hive-service", "hive");
    server.createContext(POLICY_LIST, exchange -> respond(exchange, 200, "[]"));

    initializeHivePlugin();

    Assertions.assertEquals(
        List.of(
            "GET " + SERVICE_LOOKUP,
            "POST " + SERVICE_PATH,
            "GET " + SERVICE_LOOKUP,
            "GET " + POLICY_LIST),
        requests);
  }

  @Test
  void testRecoveryWaitsOnlyForUnmanagedGrantsInNamedDefaultPolicy() throws Exception {
    stubServiceCreation(409, "Conflict", 200, "hive-service", "hive");
    RangerPolicy policy = defaultHivePolicy();
    RangerPolicy.RangerPolicyItem deny = new RangerPolicy.RangerPolicyItem();
    deny.addRole("GRAVITINO_reader");
    deny.addAccess(new RangerPolicy.RangerPolicyItemAccess("select"));
    policy.addDenyPolicyItem(deny);
    server.createContext(
        POLICY_LIST,
        exchange -> {
          respond(exchange, 200, MAPPER.writeValueAsString(List.of(policy)));
          // The creator removes public CREATE but keeps the name and managed DENY.
          policy.setPolicyItems(List.of());
        });

    initializeHivePlugin();

    Assertions.assertEquals(2, requests.stream().filter(("GET " + POLICY_LIST)::equals).count());
  }

  @Test
  void testRecoveryFailsIfCleanupDoesNotFinish() throws Exception {
    stubServiceCreation(409, "Conflict", 200, "hive-service", "hive");
    String defaults = MAPPER.writeValueAsString(List.of(defaultHivePolicy()));
    server.createContext(POLICY_LIST, exchange -> respond(exchange, 200, defaults));

    AuthorizationPluginException error =
        Assertions.assertThrows(AuthorizationPluginException.class, this::initializeHivePlugin);
    Assertions.assertTrue(
        error.getMessage().contains("Timed out waiting for default policy cleanup"));
    Assertions.assertEquals(6, requests.stream().filter(("GET " + POLICY_LIST)::equals).count());
  }

  @Test
  void testRecoveryFailsIfPolicyLookupFails() {
    stubServiceCreation(409, "Conflict", 200, "hive-service", "hive");
    server.createContext(
        POLICY_LIST,
        exchange -> respond(exchange, 403, "{\"statusCode\":1,\"msgDesc\":\"forbidden\"}"));

    AuthorizationPluginException error =
        Assertions.assertThrows(AuthorizationPluginException.class, this::initializeHivePlugin);
    Assertions.assertTrue(error.getMessage().contains("Failed to check default policies"));
    Assertions.assertInstanceOf(RangerServiceException.class, error.getCause());
    Assertions.assertEquals(4, requests.size());
  }

  @ParameterizedTest
  @CsvSource({"404,hive-service,hive", "200,hive-service,hdfs", "200,other,hive"})
  void testUnverifiedServiceCreationConflict(int lookupStatus, String name, String type) {
    stubServiceCreation(400, DUPLICATE, lookupStatus, name, type);

    AuthorizationPluginException error =
        Assertions.assertThrows(AuthorizationPluginException.class, this::initializeHivePlugin);
    Assertions.assertTrue(error.getMessage().contains(DUPLICATE));
    Assertions.assertEquals(3, requests.size());
  }

  @Test
  void testOtherCreateFailurePropagates() {
    stubServiceCreation(400, "Invalid service configuration", 200, "hive-service", "hive");

    AuthorizationPluginException error =
        Assertions.assertThrows(AuthorizationPluginException.class, this::initializeHivePlugin);
    Assertions.assertTrue(error.getMessage().contains("Invalid service configuration"));
    Assertions.assertEquals(List.of("GET " + SERVICE_LOOKUP, "POST " + SERVICE_PATH), requests);
  }

  @Test
  void testServiceCreatorRemovesDefaultPolicies() throws Exception {
    String policyPath = "/service/public/v2/api/policy/11";
    Map<Long, RangerPolicy> policies = new ConcurrentHashMap<>();
    server.createContext(
        SERVICE_PATH,
        exchange -> {
          policies.put(11L, defaultHivePolicy());
          respond(exchange, 200, "{\"name\":\"hive-service\"}");
        });
    stubPolicies(policies);

    initializeHivePlugin();

    Assertions.assertEquals(
        List.of(
            "GET " + SERVICE_LOOKUP,
            "POST " + SERVICE_PATH,
            "GET " + POLICY_LIST,
            "DELETE " + policyPath),
        requests);
    Assertions.assertTrue(client.getPoliciesInService("hive-service").isEmpty());
  }

  @ParameterizedTest
  @CsvSource({"HadoopSQL, all - database, all - path", "HDFS, all - path, all - database"})
  void testCleanupMatchesExactNamesForServiceType(
      String type, String defaultName, String otherTypeName) {
    Map<Long, RangerPolicy> policies = new ConcurrentHashMap<>();
    server.createContext(
        SERVICE_PATH,
        exchange -> {
          for (String name : List.of(defaultName, defaultName + " custom", otherTypeName)) {
            RangerPolicy policy = new RangerPolicy();
            policy.setName(name);
            policy.setId(11L + policies.size());
            policies.put(policy.getId(), policy);
          }
          respond(exchange, 200, "{\"name\":\"hive-service\"}");
        });
    stubPolicies(policies);

    if ("HDFS".equals(type)) {
      new RangerAuthorizationHDFSPlugin("metalake", pluginConfig(type));
    } else {
      initializeHivePlugin();
    }
    Assertions.assertEquals(Set.of(12L, 13L), policies.keySet());
  }

  @ParameterizedTest
  @CsvSource({
    "ALLOW, TABLE, db.t",
    "DENY, TABLE, db.t",
    "ALLOW, SCHEMA, default",
    "DENY, SCHEMA, default"
  })
  void testServiceCreatorPreservesGrantsBeforeListing(
      Privilege.Condition condition, MetadataObject.Type type, String resource) throws Exception {
    Map<Long, RangerPolicy> policies = new ConcurrentHashMap<>();
    CompletableFuture<HttpExchange> creatorPost = new CompletableFuture<>();
    stubServiceLookup(policies);
    server.createContext(
        SERVICE_PATH,
        exchange -> {
          policies.put(11L, defaultHivePolicy());
          creatorPost.complete(exchange);
        });
    stubPolicies(policies);

    CompletableFuture<?> creator = CompletableFuture.supplyAsync(this::initializeHivePlugin);
    HttpExchange pending = creatorPost.get(10, TimeUnit.SECONDS);
    try {
      // A normal lookup can already see the service before the creator receives its response.
      grantSelect(condition, type, resource);
    } finally {
      respond(pending, 200, SERVICE);
    }
    creator.get(10, TimeUnit.SECONDS);

    // The default schema grant shares Ranger's default policy, which keeps its original name.
    String table = type == MetadataObject.Type.TABLE ? resource : resource + ".*";
    assertSelectGrants(
        policies,
        condition,
        table,
        type == MetadataObject.Type.TABLE ? table + ".*" : DEFAULT_DB_POLICY);
  }

  @ParameterizedTest
  @EnumSource(Privilege.Condition.class)
  void testRecoveryWaitsForCleanupAfterPolicyListing(Privilege.Condition condition)
      throws Exception {
    Map<Long, RangerPolicy> policies = new ConcurrentHashMap<>();
    CompletableFuture<HttpExchange> creatorPost = new CompletableFuture<>();
    CompletableFuture<HttpExchange> conflictingPost = new CompletableFuture<>();
    CompletableFuture<HttpExchange> creatorList = new CompletableFuture<>();
    CompletableFuture<Void> recoveryChecked = new CompletableFuture<>();
    stubServiceLookup(policies);
    server.createContext(
        SERVICE_PATH,
        exchange -> {
          readBody(exchange);
          if (!creatorPost.complete(exchange)) {
            conflictingPost.complete(exchange);
          }
        });
    stubPolicyWrites(policies);
    server.createContext(
        POLICY_LIST,
        exchange -> {
          if (!creatorList.complete(exchange)) {
            respond(exchange, 200, MAPPER.writeValueAsString(policies.values()));
            recoveryChecked.complete(null);
          }
        });

    // Both plugins see 404. Hold the conflict until the creator has taken its snapshot.
    CompletableFuture<?> creator = CompletableFuture.supplyAsync(this::initializeHivePlugin);
    HttpExchange first = creatorPost.get(10, TimeUnit.SECONDS);
    CompletableFuture<?> grant =
        CompletableFuture.runAsync(
            () -> grantSelect(condition, MetadataObject.Type.SCHEMA, "default"));
    HttpExchange second = conflictingPost.get(10, TimeUnit.SECONDS);
    policies.put(11L, defaultHivePolicy());
    respond(first, 200, SERVICE);
    HttpExchange listing = creatorList.get(10, TimeUnit.SECONDS);
    String snapshot = MAPPER.writeValueAsString(policies.values());
    respond(second, 400, MAPPER.writeValueAsString(Map.of("statusCode", 1, "msgDesc", DUPLICATE)));
    // Without a cleanup check the grant finishes first and the stale DELETE loses default.*.*.
    CompletableFuture.anyOf(recoveryChecked, grant).get(10, TimeUnit.SECONDS);
    respond(listing, 200, snapshot);
    CompletableFuture.allOf(creator, grant).get(10, TimeUnit.SECONDS);

    assertSelectGrants(policies, condition, "default.*", "default.*.*");
    Assertions.assertTrue(recoveryChecked.isDone());
    Assertions.assertTrue(
        requests.indexOf("DELETE /service/public/v2/api/policy/11")
            < requests.indexOf("POST /service/public/v2/api/policy"));
  }

  private void stubServiceLookup(Map<Long, RangerPolicy> policies) {
    server.createContext(
        SERVICE_LOOKUP,
        exchange -> {
          if (policies.isEmpty()) {
            respond(exchange, 404, "{\"statusCode\":1,\"msgDesc\":\"not found\"}");
          } else {
            respond(exchange, 200, SERVICE);
          }
        });
  }

  private void grantSelect(
      Privilege.Condition condition, MetadataObject.Type type, String resource) {
    RangerAuthorizationHadoopSQLPlugin plugin = initializeHivePlugin();
    Role role = Mockito.mock(Role.class);
    Mockito.when(role.name()).thenReturn("reader");
    SecurableObject target =
        SecurableObjects.parse(
            "catalog." + resource,
            type,
            List.of(
                condition == Privilege.Condition.ALLOW
                    ? Privileges.SelectTable.allow()
                    : Privileges.SelectTable.deny()));
    Assertions.assertTrue(
        plugin.onRoleUpdated(role, RoleChange.addSecurableObject(role.name(), target)));
  }

  private static void assertSelectGrants(
      Map<Long, RangerPolicy> policies,
      Privilege.Condition condition,
      String table,
      String columns) {
    boolean allow = condition == Privilege.Condition.ALLOW;
    Assertions.assertEquals(
        Set.of(table, columns),
        policies.values().stream().map(RangerPolicy::getName).collect(Collectors.toSet()));
    for (RangerPolicy policy : policies.values()) {
      Assertions.assertTrue(
          (allow ? policy.getDenyPolicyItems() : policy.getPolicyItems()).isEmpty());
      List<RangerPolicy.RangerPolicyItem> items =
          allow ? policy.getPolicyItems() : policy.getDenyPolicyItems();
      Assertions.assertEquals(2, items.size());
      Assertions.assertEquals(
          Set.of("read", "select"),
          items.stream()
              .map(item -> item.getAccesses().get(0).getType())
              .collect(Collectors.toSet()));
      items.forEach(item -> Assertions.assertEquals(List.of("GRAVITINO_reader"), item.getRoles()));
    }
  }

  private static RangerPolicy defaultHivePolicy() {
    RangerPolicy defaultPolicy = new RangerPolicy();
    defaultPolicy.setId(11L);
    RangerPolicy.RangerPolicyItem grant = new RangerPolicy.RangerPolicyItem();
    grant.setGroups(List.of("public"));
    grant.setAccesses(List.of(new RangerPolicy.RangerPolicyItemAccess("create")));
    defaultPolicy.setPolicyItems(List.of(grant));
    defaultPolicy.setName(DEFAULT_DB_POLICY);
    defaultPolicy.setResource("database", new RangerPolicy.RangerPolicyResource("default"));
    defaultPolicy.setResource("table", new RangerPolicy.RangerPolicyResource("*"));
    defaultPolicy.setResource("column", new RangerPolicy.RangerPolicyResource("*"));
    return defaultPolicy;
  }

  private void stubPolicies(Map<Long, RangerPolicy> policies) {
    server.createContext(
        POLICY_LIST,
        exchange -> respond(exchange, 200, MAPPER.writeValueAsString(policies.values())));
    stubPolicyWrites(policies);
  }

  private void stubPolicyWrites(Map<Long, RangerPolicy> policies) {
    String path = "/service/public/v2/api/policy";
    server.removeContext(path);
    server.createContext(
        path,
        exchange -> {
          switch (exchange.getRequestMethod()) {
            case "GET":
              // Only the default policy can match an incoming grant on these two resources.
              RangerPolicy defaultPolicy = policies.get(11L);
              respond(
                  exchange,
                  200,
                  defaultPolicy == null ? "[]" : MAPPER.writeValueAsString(List.of(defaultPolicy)));
              break;
            case "POST":
            case "PUT":
              RangerPolicy policy = MAPPER.readValue(readBody(exchange), RangerPolicy.class);
              if (policy.getId() == null) {
                policy.setId(12L + policies.size());
              }
              policies.put(policy.getId(), policy);
              respond(exchange, 200, MAPPER.writeValueAsString(policy));
              break;
            case "DELETE":
              policies.remove(
                  Long.valueOf(exchange.getRequestURI().getPath().substring(path.length() + 1)));
              respond(exchange, 204, null);
              break;
            default:
              respond(exchange, 405, null);
          }
        });
  }

  private void stubServiceCreation(
      int createStatus, String message, int lookupStatus, String name, String type) {
    server.createContext(
        SERVICE_LOOKUP,
        exchange -> {
          if (requests.isEmpty() || lookupStatus == 404) {
            respond(exchange, 404, "{\"statusCode\":1,\"msgDesc\":\"not found\"}");
          } else {
            respond(
                exchange,
                lookupStatus,
                MAPPER.writeValueAsString(Map.of("name", name, "type", type)));
          }
        });
    server.createContext(
        SERVICE_PATH,
        exchange ->
            respond(
                exchange,
                createStatus,
                MAPPER.writeValueAsString(Map.of("statusCode", 1, "msgDesc", message))));
  }

  private RangerAuthorizationHadoopSQLPlugin initializeHivePlugin() {
    return new RangerAuthorizationHadoopSQLPlugin("metalake", pluginConfig("HadoopSQL"));
  }

  private Map<String, String> pluginConfig(String type) {
    return Map.of(
        BaseAuthorization.METALAKE_ID, "1",
        BaseAuthorization.CATALOG_ID, "2",
        RangerAuthorizationProperties.RANGER_ADMIN_URL,
            "http://" + LOOPBACK + ":" + server.getAddress().getPort(),
        RangerAuthorizationProperties.RANGER_AUTH_TYPE, "simple",
        RangerAuthorizationProperties.RANGER_USERNAME, "admin",
        RangerAuthorizationProperties.RANGER_PASSWORD, "password",
        RangerAuthorizationProperties.RANGER_SERVICE_NAME, "hive-service",
        RangerAuthorizationProperties.RANGER_SERVICE_TYPE, type,
        RangerAuthorizationProperties.RANGER_SERVICE_CREATE_IF_ABSENT, "true");
  }

  private static String userJson(long id, String requestBody) throws IOException {
    JsonNode request = MAPPER.readTree(requestBody);
    return "{\"id\":"
        + id
        + ",\"createDate\":\"2024-05-01T10:00:00Z\",\"name\":\""
        + request.get("name").asText()
        + "\",\"status\":1,\"isVisible\":1,\"userSource\":1,\"groupIdList\":[],"
        + "\"userRoleList\":[\"ROLE_USER\"],\"fieldAddedByNewerRangerAdmin\":true}";
  }

  private String readBody(HttpExchange exchange) throws IOException {
    try (InputStream in = exchange.getRequestBody()) {
      String body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
      requestBodies.put(exchange.getRequestMethod() + " " + exchange.getRequestURI(), body);
      return body;
    }
  }

  private void respond(HttpExchange exchange, int status, String body) throws IOException {
    requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
    if (body == null) {
      exchange.sendResponseHeaders(status, -1);
      exchange.close();
      return;
    }
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().add("Content-Type", "application/json");
    exchange.sendResponseHeaders(status, bytes.length);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(bytes);
    }
  }
}

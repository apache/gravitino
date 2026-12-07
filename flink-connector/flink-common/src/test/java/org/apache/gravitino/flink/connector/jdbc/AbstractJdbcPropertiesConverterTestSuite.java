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

package org.apache.gravitino.flink.connector.jdbc;

import com.google.common.collect.ImmutableMap;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.catalog.ObjectPath;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Test for {@link JdbcPropertiesConverter} */
public abstract class AbstractJdbcPropertiesConverterTestSuite {

  String username = "testUser";
  String password = "testPassword";
  String gravitinoUrl = "jdbc:mysql://192.168.1.1:3306";
  String flinkUrl = "jdbc:mysql://192.168.1.1:3306/";
  String gravitinoUrlWithParameter = "jdbc:mysql://192.168.1.1:3306/myDatabase?useSSL=false";
  String gravitinoUrlWithDomain = "jdbc:postgresql://db.example.com/myDatabase";
  String flinkUrlWithDomain = "jdbc:postgresql://db.example.com/";
  String defaultDatabase = "test";

  Map<String, String> catalogProperties;

  private static final String FLINK_BYPASS_DEFAULT_DATABASE = "flink.bypass.default-database";

  {
    catalogProperties =
        ImmutableMap.of(
            JdbcPropertiesConstants.GRAVITINO_JDBC_USER,
            username,
            JdbcPropertiesConstants.GRAVITINO_JDBC_PASSWORD,
            password,
            JdbcPropertiesConstants.GRAVITINO_JDBC_URL,
            gravitinoUrl,
            FLINK_BYPASS_DEFAULT_DATABASE,
            defaultDatabase);
  }

  protected abstract JdbcPropertiesConverter getConverter(Map<String, String> catalogOptions);

  @Test
  public void testToJdbcCatalogProperties() {
    Map<String, String> properties =
        getConverter(catalogProperties).toFlinkCatalogProperties(catalogProperties);
    Assertions.assertEquals(username, properties.get(JdbcPropertiesConstants.FLINK_JDBC_USER));
    Assertions.assertEquals(password, properties.get(JdbcPropertiesConstants.FLINK_JDBC_PASSWORD));
    Assertions.assertEquals(flinkUrl, properties.get(JdbcPropertiesConstants.FLINK_JDBC_URL));
    Assertions.assertEquals(
        defaultDatabase, properties.get(JdbcPropertiesConstants.FLINK_JDBC_DEFAULT_DATABASE));
  }

  @Test
  public void testToJdbcCatalogPropertiesUsingUrlWithParameter() {
    Map<String, String> catalogPropertiesUsingUrlWithParameter = new HashMap<>(catalogProperties);
    catalogPropertiesUsingUrlWithParameter.put(
        JdbcPropertiesConstants.GRAVITINO_JDBC_URL, gravitinoUrlWithParameter);
    Map<String, String> properties =
        getConverter(catalogPropertiesUsingUrlWithParameter)
            .toFlinkCatalogProperties(catalogPropertiesUsingUrlWithParameter);
    Assertions.assertEquals(username, properties.get(JdbcPropertiesConstants.FLINK_JDBC_USER));
    Assertions.assertEquals(password, properties.get(JdbcPropertiesConstants.FLINK_JDBC_PASSWORD));
    Assertions.assertEquals(flinkUrl, properties.get(JdbcPropertiesConstants.FLINK_JDBC_URL));
    Assertions.assertEquals(
        defaultDatabase, properties.get(JdbcPropertiesConstants.FLINK_JDBC_DEFAULT_DATABASE));
  }

  @Test
  public void testToJdbcCatalogPropertiesWithBypassBaseUrl() {
    String bypassBaseUrl = "jdbc:mysql://127.0.0.1:13306/";
    Map<String, String> catalogPropertiesWithBypassUrl = new HashMap<>(catalogProperties);
    catalogPropertiesWithBypassUrl.put("flink.bypass.base-url", bypassBaseUrl);
    Map<String, String> properties =
        getConverter(catalogPropertiesWithBypassUrl)
            .toFlinkCatalogProperties(catalogPropertiesWithBypassUrl);
    Assertions.assertEquals(bypassBaseUrl, properties.get(JdbcPropertiesConstants.FLINK_JDBC_URL));

    // jdbc-url is not parsed for the base-url when flink.bypass.base-url is set.
    catalogPropertiesWithBypassUrl.put(JdbcPropertiesConstants.GRAVITINO_JDBC_URL, "jdbc:invalid");
    properties =
        getConverter(catalogPropertiesWithBypassUrl)
            .toFlinkCatalogProperties(catalogPropertiesWithBypassUrl);
    Assertions.assertEquals(bypassBaseUrl, properties.get(JdbcPropertiesConstants.FLINK_JDBC_URL));
  }

  @Test
  public void testToJdbcCatalogPropertiesUsingDomainUrl() {
    Map<String, String> catalogPropertiesWithDomainUrl = new HashMap<>(catalogProperties);
    catalogPropertiesWithDomainUrl.put(
        JdbcPropertiesConstants.GRAVITINO_JDBC_URL, gravitinoUrlWithDomain);
    Map<String, String> properties =
        getConverter(catalogPropertiesWithDomainUrl)
            .toFlinkCatalogProperties(catalogPropertiesWithDomainUrl);
    Assertions.assertEquals(username, properties.get(JdbcPropertiesConstants.FLINK_JDBC_USER));
    Assertions.assertEquals(password, properties.get(JdbcPropertiesConstants.FLINK_JDBC_PASSWORD));
    Assertions.assertEquals(
        flinkUrlWithDomain, properties.get(JdbcPropertiesConstants.FLINK_JDBC_URL));
    Assertions.assertEquals(
        defaultDatabase, properties.get(JdbcPropertiesConstants.FLINK_JDBC_DEFAULT_DATABASE));
  }

  @Test
  public void testToJdbcCatalogPropertiesUsingUrlWithIpv6Host() {
    // The authority of the URL ends at the first slash or question mark, not at a colon: an IPv6
    // address in brackets stays whole.
    assertBaseUrl(
        "jdbc:postgresql://[2001:db8::1]:5432/myDatabase", "jdbc:postgresql://[2001:db8::1]:5432/");
    assertBaseUrl("jdbc:postgresql://[2001:db8::1]/myDatabase", "jdbc:postgresql://[2001:db8::1]/");
    assertBaseUrl(
        "jdbc:postgresql://[2001:db8::1]:5432/myDatabase?ssl=true",
        "jdbc:postgresql://[2001:db8::1]:5432/");
  }

  @Test
  public void testToJdbcCatalogPropertiesUsingUrlWithUserInfo() {
    assertBaseUrl(
        "jdbc:mysql://user:password@localhost:3306/myDatabase",
        "jdbc:mysql://user:password@localhost:3306/");
  }

  @Test
  public void testToJdbcCatalogPropertiesUsingUrlWithSeveralHosts() {
    assertBaseUrl(
        "jdbc:mysql://host1:3306,host2:3307/myDatabase", "jdbc:mysql://host1:3306,host2:3307/");
  }

  @Test
  public void testToJdbcCatalogPropertiesUsingUrlWithoutDatabase() {
    // A slash does not belong to the authority either, and an authority of one character is taken.
    assertBaseUrl("jdbc:mysql://localhost:3306/", "jdbc:mysql://localhost:3306/");
    assertBaseUrl("jdbc:mysql://localhost:3306", "jdbc:mysql://localhost:3306/");
    assertBaseUrl("jdbc:mysql://localhost/", "jdbc:mysql://localhost/");
    assertBaseUrl("jdbc:mysql://localhost", "jdbc:mysql://localhost/");
    assertBaseUrl("jdbc:mysql://h", "jdbc:mysql://h/");
  }

  @Test
  public void testToJdbcCatalogPropertiesUsingUrlWithQueryParameters() {
    // A question mark ends the authority wherever it stands: with and without a port before it,
    // with and without a database before it, and with text after it.
    assertBaseUrl(
        "jdbc:mysql://localhost:3306/myDatabase?useSSL=false", "jdbc:mysql://localhost:3306/");
    assertBaseUrl("jdbc:mysql://localhost/myDatabase?useSSL=false", "jdbc:mysql://localhost/");
    assertBaseUrl("jdbc:mysql://localhost:3306?useSSL=false", "jdbc:mysql://localhost:3306/");
    assertBaseUrl("jdbc:mysql://localhost?useSSL=false", "jdbc:mysql://localhost/");
    assertBaseUrl("jdbc:mysql://localhost?useSSL=false/myDatabase", "jdbc:mysql://localhost/");
  }

  @Test
  public void testToJdbcCatalogPropertiesUsingUrlWithEmptyOrNonnumericPort() {
    // The port is not examined: what stands between the host and the first slash is kept. Before,
    // only digits at the beginning of it were kept.
    assertBaseUrl("jdbc:mysql://host:/myDatabase", "jdbc:mysql://host:/");
    assertBaseUrl("jdbc:mysql://host:abc/myDatabase", "jdbc:mysql://host:abc/");
    assertBaseUrl("jdbc:mysql://host:123abc/myDatabase", "jdbc:mysql://host:123abc/");
  }

  @Test
  public void testToJdbcCatalogPropertiesUsingUrlWithoutHost() {
    // The three URLs have no host and are refused.
    assertUrlIsRefused("jdbc:mysql:///myDatabase");
    assertUrlIsRefused("jdbc:mysql://:3306/myDatabase");
    assertUrlIsRefused("jdbc:mysql://?useSSL=false");
  }

  @Test
  public void testToGravitinoCatalogProperties() {
    Configuration configuration =
        Configuration.fromMap(
            ImmutableMap.of(
                JdbcPropertiesConstants.FLINK_JDBC_USER,
                username,
                JdbcPropertiesConstants.FLINK_JDBC_PASSWORD,
                password,
                JdbcPropertiesConstants.FLINK_JDBC_URL,
                flinkUrl,
                JdbcPropertiesConstants.FLINK_JDBC_DEFAULT_DATABASE,
                defaultDatabase));
    Map<String, String> properties =
        getConverter(catalogProperties).toGravitinoCatalogProperties(configuration);

    Assertions.assertEquals(username, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_USER));
    Assertions.assertEquals(
        password, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_PASSWORD));
    Assertions.assertEquals(flinkUrl, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_URL));
    Assertions.assertEquals(defaultDatabase, properties.get(FLINK_BYPASS_DEFAULT_DATABASE));
    Assertions.assertEquals(
        getConverter(catalogProperties).defaultDriverName(),
        properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER));
  }

  @Test
  public void testToGravitinoCatalogPropertiesWithDriver() {
    String testDriver = "testDriver";
    Configuration configuration =
        Configuration.fromMap(
            ImmutableMap.of(
                JdbcPropertiesConstants.FLINK_JDBC_USER,
                username,
                JdbcPropertiesConstants.FLINK_JDBC_PASSWORD,
                password,
                JdbcPropertiesConstants.FLINK_JDBC_URL,
                gravitinoUrl,
                JdbcPropertiesConstants.FLINK_JDBC_DEFAULT_DATABASE,
                defaultDatabase,
                JdbcPropertiesConstants.FLINK_DRIVER,
                testDriver));
    Map<String, String> properties =
        getConverter(catalogProperties).toGravitinoCatalogProperties(configuration);

    Assertions.assertEquals(username, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_USER));
    Assertions.assertEquals(
        password, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_PASSWORD));
    Assertions.assertEquals(
        gravitinoUrl, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_URL));
    Assertions.assertEquals(defaultDatabase, properties.get(FLINK_BYPASS_DEFAULT_DATABASE));
    Assertions.assertEquals(
        testDriver, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER));
  }

  @Test
  public void testToJdbcCatalogPropertiesWithoutUrl() {
    Map<String, String> catalogPropertiesWithoutUrl = new HashMap<>(catalogProperties);
    catalogPropertiesWithoutUrl.remove(JdbcPropertiesConstants.GRAVITINO_JDBC_URL);

    IllegalArgumentException ex =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                getConverter(catalogPropertiesWithoutUrl)
                    .toFlinkCatalogProperties(catalogPropertiesWithoutUrl));

    Assertions.assertTrue(ex.getMessage().contains(JdbcPropertiesConstants.GRAVITINO_JDBC_URL));
  }

  @Test
  public void testInjectedTableOptionsDoNotBecomeGravitinoTableProperties() {
    Map<String, String> catalogPropertiesWithDatabase = new HashMap<>(catalogProperties);
    catalogPropertiesWithDatabase.put(JdbcPropertiesConstants.GRAVITINO_JDBC_DATABASE, "db");
    JdbcPropertiesConverter converter = getConverter(catalogPropertiesWithDatabase);
    Map<String, String> flinkTableOptions =
        new HashMap<>(
            converter.toFlinkTableProperties(
                converter.toFlinkCatalogProperties(catalogPropertiesWithDatabase),
                ImmutableMap.of(),
                new ObjectPath("db", "source_table")));
    // CREATE TABLE ... LIKE copies the scan options alongside the user's own options.
    flinkTableOptions.put("engine", "InnoDB");

    Map<String, String> gravitinoProperties =
        converter.toGravitinoTableProperties(flinkTableOptions);

    Assertions.assertEquals(ImmutableMap.of("engine", "InnoDB"), gravitinoProperties);
    Assertions.assertEquals(
        password, flinkTableOptions.get(JdbcPropertiesConstants.FLINK_JDBC_PASSWORD));
  }

  /** Checks the base-url that the converter derives from a jdbc-url. */
  private void assertBaseUrl(String jdbcUrl, String baseUrl) {
    Map<String, String> catalogPropertiesWithUrl = new HashMap<>(catalogProperties);
    catalogPropertiesWithUrl.put(JdbcPropertiesConstants.GRAVITINO_JDBC_URL, jdbcUrl);
    Assertions.assertEquals(
        baseUrl,
        getConverter(catalogPropertiesWithUrl)
            .toFlinkCatalogProperties(catalogPropertiesWithUrl)
            .get(JdbcPropertiesConstants.FLINK_JDBC_URL),
        jdbcUrl);
  }

  /** Checks that the converter refuses a jdbc-url. */
  private void assertUrlIsRefused(String jdbcUrl) {
    Map<String, String> catalogPropertiesWithUrl = new HashMap<>(catalogProperties);
    catalogPropertiesWithUrl.put(JdbcPropertiesConstants.GRAVITINO_JDBC_URL, jdbcUrl);

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                getConverter(catalogPropertiesWithUrl)
                    .toFlinkCatalogProperties(catalogPropertiesWithUrl));

    Assertions.assertEquals("Invalid JDBC URL format.", exception.getMessage(), jdbcUrl);
  }
}

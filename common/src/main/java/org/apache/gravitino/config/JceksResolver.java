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
package org.apache.gravitino.config;

import java.lang.reflect.Method;
import java.util.Map;

/**
 * Resolves server-side passwords from a Hadoop credential store (JCEKS).
 *
 * <p> when a configuration key is absent, the key name itself is used as the credential
 * alias and the password is read via {@code org.apache.hadoop.conf.Configuration.getPassword(alias)}
 * - the same mechanism Hive/Oozie/Ranger use. No plaintext password is stored in config files,
 * process arguments or environment variables, and no key is hardcoded here (the JCEKS store
 * password is managed entirely by Hadoop).
 *
 * <p>Hadoop is accessed by reflection so this (common) module has no compile-time dependency on
 * hadoop-common; it is only required at runtime when a credential store is used.
 */
public final class JceksResolver {

  // Gravitino's Config.loadFromProperties only keeps keys starting with "gravitino.", so the
  // standard Hadoop key is not loaded into configMap. Use a gravitino-prefixed mirror key and fall
  // back to the standard key (for callers that pass a Hadoop-style map directly).
  /** Gravitino-prefixed key for the Hadoop credential provider path. */
  public static final String CREDENTIAL_PROVIDER_PATH_KEY =
      "gravitino.security.credential.provider.path";
  /** Standard Hadoop key for the credential provider path. */
  public static final String HADOOP_CREDENTIAL_PROVIDER_PATH_KEY =
      "hadoop.security.credential.provider.path";
  /** Default JCEKS credential store path used when no provider path is configured. */
  public static final String DEFAULT_CREDENTIAL_PROVIDER_PATH =
      "jceks://file/etc/gravitino/conf/gravitino.jceks";

  private JceksResolver() {}

  /** Hook for tests: override the credential lookup without a Hadoop dependency. */
  public interface CredentialReader {
    /**
     * Reads a credential from the given provider.
     *
     * @param alias the credential alias
     * @param providerPath the credential provider path
     * @return the credential value, or null when absent
     */
    String read(String alias, String providerPath);
  }

  private static volatile CredentialReader credentialReader = null;

  /**
   * Overrides the credential reader for tests.
   *
   * @param reader the test credential reader
   */
  public static void setCredentialReaderForTest(CredentialReader reader) {
    credentialReader = reader;
  }

  /**
   * Read a credential alias from the Hadoop credential store. Returns null when the alias is not in
   * the store (so callers can fall back to their normal default/validation logic).
   *
   * @param alias the credential alias
   * @param config the Gravitino configuration map
   * @return the credential value, or null when the alias is absent
   */
  public static String readCredential(String alias, Map<String, String> config) {
    String providerPath = config == null ? null : config.get(CREDENTIAL_PROVIDER_PATH_KEY);
    if (providerPath == null || providerPath.trim().isEmpty()) {
      providerPath = config == null ? null : config.get(HADOOP_CREDENTIAL_PROVIDER_PATH_KEY);
    }
    if (providerPath == null || providerPath.trim().isEmpty()) {
      providerPath = DEFAULT_CREDENTIAL_PROVIDER_PATH;
    }
    if (credentialReader != null) {
      return credentialReader.read(alias, providerPath.trim());
    }
    return readFromCredentialStore(alias, providerPath.trim());
  }

  /**
   * when a config key is absent, use the key name itself as the credential alias.
   *
   * @param key the missing configuration key, used as the credential alias
   * @param config the Gravitino configuration map
   * @return the credential value, or null when not available
   */
  public static String resolveMissingKey(String key, Map<String, String> config) {
    if (key == null || key.isEmpty()) {
      return null;
    }
    try {
      return readCredential(key, config);
    } catch (RuntimeException e) {
      return null;
    }
  }

  /** Use Hadoop Configuration.getPassword() via reflection (no compile-time hadoop dependency). */
  private static String readFromCredentialStore(String alias, String providerPath) {
    try {
      Class<?> confClass = Class.forName("org.apache.hadoop.conf.Configuration");
      Object conf = confClass.getDeclaredConstructor().newInstance();
      Method set = confClass.getMethod("set", String.class, String.class);
      // Hadoop Configuration only recognizes the standard (non-prefixed) key.
      set.invoke(conf, HADOOP_CREDENTIAL_PROVIDER_PATH_KEY, providerPath);
      Method getPassword = confClass.getMethod("getPassword", String.class);
      char[] password = (char[]) getPassword.invoke(conf, alias);
      return password == null ? null : new String(password);
    } catch (ClassNotFoundException e) {
      // hadoop-common is not on the runtime classpath -> no credential store available.
      return null;
    } catch (Exception e) {
      throw new IllegalStateException(
          "Failed to read credential '" + alias + "' from provider " + providerPath, e);
    }
  }
}

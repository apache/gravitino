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
package org.apache.gravitino.catalog.hadoop.fs;

import static org.apache.gravitino.catalog.hadoop.fs.Constants.AUTH_KERBEROS;
import static org.apache.gravitino.catalog.hadoop.fs.Constants.FS_DISABLE_CACHE;
import static org.apache.gravitino.catalog.hadoop.fs.FileSystemProvider.GRAVITINO_BYPASS;
import static org.apache.gravitino.catalog.hadoop.fs.HDFSFileSystemProvider.IPC_FALLBACK_TO_SIMPLE_AUTH_ALLOWED;
import static org.apache.gravitino.catalog.hadoop.fs.HDFSFileSystemProvider.additionalHDFSConfig;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHENTICATION;

import java.io.File;
import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.lang.reflect.Method;
import java.net.URLEncoder;
import java.security.PrivilegedExceptionAction;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import javax.annotation.Nullable;
import net.sf.cglib.proxy.Enhancer;
import net.sf.cglib.proxy.MethodInterceptor;
import net.sf.cglib.proxy.MethodProxy;
import org.apache.gravitino.catalog.hadoop.auth.KerberosAuthUtils;
import org.apache.gravitino.catalog.hadoop.auth.KerberosClient;
import org.apache.gravitino.catalog.hadoop.fs.kerberos.AuthenticationConfig;
import org.apache.gravitino.catalog.hadoop.fs.kerberos.KerberosConfig;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.utils.ExceptionMessages;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** A FileSystem wrapper that runs all operations under a specific UGI (UserGroupInformation). */
public class HDFSFileSystemProxy implements MethodInterceptor {

  private static final Logger LOG = LoggerFactory.getLogger(HDFSFileSystemProxy.class);

  public static final String GRAVITINO_KEYTAB_FORMAT = "keytabs/gravitino-%s";

  /**
   * Separates an authority from the encoded login settings in {@link #loginSettingsToAuthority}.
   */
  public static final char LOGIN_SETTINGS_SEPARATOR = '|';

  private static final String GRAVITINO_ID_KEY = "gravitino.identifier";

  @Nullable private KerberosClient kerberosClient;
  protected UserGroupInformation initUgi;
  private FileSystem fs;
  private Configuration configuration;
  protected boolean impersonationEnabled;
  protected String kerberosRealm;

  protected HDFSFileSystemProxy() {}

  /**
   * Create a HDFSAuthenticationFileSystem with the given path and configuration. Supports both
   * simple and Kerberos authentication.
   *
   * @param path the HDFS path
   * @param config the configuration map of Gravitino
   */
  public HDFSFileSystemProxy(Path path, Map<String, String> config) {
    initFileSystem(path, config);
  }

  protected void initFileSystem(Path path, Map<String, String> config) {
    initFileSystem(path, config, null);
  }

  /**
   * Logs in and creates the file system with the given Hadoop configuration.
   *
   * @param path the HDFS path
   * @param config the configuration map of Gravitino
   * @param hadoopConf the configuration {@link #hadoopConfiguration(Map)} built from {@code
   *     config}, or null to build it here
   */
  protected void initFileSystem(
      Path path, Map<String, String> config, @Nullable Configuration hadoopConf) {
    try {
      Configuration conf = hadoopConf != null ? hadoopConf : hadoopConfiguration(config);
      this.configuration = conf;

      AuthenticationConfig authenticationConfig = new AuthenticationConfig(config, configuration);
      this.impersonationEnabled = authenticationConfig.isImpersonationEnabled();
      String authType = authenticationConfig.getAuthType();
      if (AUTH_KERBEROS.equalsIgnoreCase(authType)) {
        // Already set in a configuration that hadoopConfiguration built, maybe not in one built
        // otherwise.
        useKerberos(configuration);
        this.initUgi = initKerberosUgi(config, configuration);
      } else {
        this.initUgi = UserGroupInformation.getCurrentUser();
      }

      UserGroupInformation requestUgi = getRequestUser();
      this.fs =
          requestUgi.doAs(
              (PrivilegedExceptionAction<FileSystem>)
                  () -> FileSystem.newInstance(path.toUri(), conf));

    } catch (GravitinoRuntimeException e) {
      close();
      throw e;
    } catch (Exception e) {
      close();
      throw new GravitinoRuntimeException(e, "Failed to create HDFS FileSystem with UGI: %s", path);
    }
  }

  /**
   * Get the proxied FileSystem instance.
   *
   * @return the proxied FileSystem
   * @throws IOException if an I/O error occurs
   */
  public FileSystem getProxy() throws IOException {
    Enhancer e = new Enhancer();
    ClassLoader enhancerClassLoader = Enhancer.class.getClassLoader();
    e.setClassLoader(enhancerClassLoader);
    e.setSuperclass(fs.getClass());
    e.setCallback(this);
    FileSystem proxyFs = (FileSystem) e.create();
    fs.setConf(configuration);
    return proxyFs;
  }

  @Override
  public Object intercept(Object o, Method method, Object[] objects, MethodProxy methodProxy)
      throws Throwable {
    // Intercept close() method to clean up the Kerberos renewal executor
    boolean isCloseMethod = "close".equals(method.getName());
    try {
      Object result = invokeWithUgi(methodProxy, objects);
      // Close the Kerberos renewal executor after FileSystem.close()
      if (isCloseMethod) {
        close();
      }
      return result;
    } catch (Throwable e) {
      if (isCloseMethod) {
        close();
      }
      throw e;
    }
  }

  protected UserGroupInformation getRequestUser() {
    return initUgi;
  }

  /**
   * Returns the settings that decide how a proxy created with the given configurations logs in: the
   * authentication type, whether impersonation is enabled, and with Kerberos authentication the
   * principal, keytab URI and krb5.conf. Values from {@code config.resources} files and variable
   * expansion count.
   *
   * @param config the configuration map of Gravitino
   * @param configuration the configuration {@link #hadoopConfiguration(Map)} built from {@code
   *     config}
   * @return the login settings, keyed by their configuration keys
   */
  public static Map<String, String> loginSettings(
      Map<String, String> config, Configuration configuration) {
    AuthenticationConfig authenticationConfig = new AuthenticationConfig(config, configuration);
    Map<String, String> settings = new HashMap<>();
    // The login compares the type ignoring case.
    settings.put(
        AuthenticationConfig.AUTH_TYPE_KEY,
        authenticationConfig.getAuthType().toLowerCase(Locale.ROOT));
    settings.put(
        AuthenticationConfig.IMPERSONATION_ENABLE_KEY,
        String.valueOf(authenticationConfig.isImpersonationEnabled()));
    if (AUTH_KERBEROS.equalsIgnoreCase(authenticationConfig.getAuthType())) {
      // Raw values: a blank principal fails the login, not the lookup of these settings.
      KerberosConfig kerberosConfig = new KerberosConfig(config, configuration);
      settings.put(
          KerberosConfig.PRINCIPAL_KEY, kerberosConfig.getRawString(KerberosConfig.PRINCIPAL_KEY));
      settings.put(
          KerberosConfig.KEY_TAB_URI_KEY,
          kerberosConfig.getRawString(KerberosConfig.KEY_TAB_URI_KEY));
      // The login applies it to the whole JVM; a changed one takes effect with a new login. An
      // empty value is applied too, unlike an unset one.
      String krb5Conf = configuration.get(Constants.HADOOP_KRB5_CONF);
      if (krb5Conf != null) {
        settings.put(Constants.HADOOP_KRB5_CONF, krb5Conf);
      }
    }
    return Collections.unmodifiableMap(settings);
  }

  /**
   * Serializes login settings into a stable string: entries sorted by key, written as {@code k=v}
   * and joined by {@code &}, with keys and values URL-encoded. A null value is written as the bare
   * key, so it differs from an empty value. The result contains no {@link
   * #LOGIN_SETTINGS_SEPARATOR}, because the encoder escapes it.
   *
   * @param settings the login settings, see {@link #loginSettings(Map, Configuration)}
   * @return the encoded settings
   */
  public static String encodeLoginSettings(Map<String, String> settings) {
    StringBuilder builder = new StringBuilder();
    for (Map.Entry<String, String> entry : new TreeMap<>(settings).entrySet()) {
      if (builder.length() > 0) {
        builder.append('&');
      }
      builder.append(urlEncode(entry.getKey()));
      if (entry.getValue() != null) {
        builder.append('=').append(urlEncode(entry.getValue()));
      }
    }
    return builder.toString();
  }

  /**
   * Appends encoded login settings to an authority, so that file systems that log in differently
   * have different authorities. The separator is always added, even for empty settings, and the
   * encoded settings never contain it. Splitting at the last separator therefore recovers the
   * authority and the settings, and different pairs never give the same result.
   *
   * @param authority the authority, may be null for a path without one
   * @param encodedSettings the result of {@link #encodeLoginSettings(Map)}
   * @return the authority followed by the separator and the encoded settings
   */
  public static String loginSettingsToAuthority(
      @Nullable String authority, String encodedSettings) {
    return (authority == null ? "" : authority) + LOGIN_SETTINGS_SEPARATOR + encodedSettings;
  }

  private static String urlEncode(String value) {
    try {
      return URLEncoder.encode(value, "UTF-8");
    } catch (UnsupportedEncodingException e) {
      // UTF-8 is always supported.
      throw new IllegalStateException(e);
    }
  }

  /**
   * Builds the Hadoop configuration a proxy logs in and connects with. It reads the {@code
   * config.resources} files.
   *
   * @param config the configuration map of Gravitino
   * @return the Hadoop configuration
   */
  public static Configuration hadoopConfiguration(Map<String, String> config) {
    Configuration conf =
        FileSystemUtils.createCompatibleConfiguration(
            GRAVITINO_BYPASS, additionalHDFSConfig(config));
    conf.setBoolean(FS_DISABLE_CACHE, true);
    conf.setBoolean(IPC_FALLBACK_TO_SIMPLE_AUTH_ALLOWED, true);
    if (AUTH_KERBEROS.equalsIgnoreCase(new AuthenticationConfig(config, conf).getAuthType())) {
      // Set before the principal is read, as the principal may refer to this property.
      useKerberos(conf);
    }
    return conf;
  }

  /** Invoke the method on the underlying FileSystem using ugi.doAs. */
  protected Object invokeWithUgi(MethodProxy methodProxy, Object[] objects) throws Throwable {
    UserGroupInformation currentUgi = getRequestUser();
    return currentUgi.doAs(
        (PrivilegedExceptionAction<Object>)
            () -> {
              try {
                return methodProxy.invoke(fs, objects);
              } catch (IOException e) {
                throw e;
              } catch (Throwable e) {
                if (RuntimeException.class.isAssignableFrom(e.getClass())) {
                  throw (RuntimeException) e;
                }
                throw ExceptionMessages.wrap("Failed to invoke method", e);
              }
            });
  }

  private synchronized void close() {
    if (kerberosClient != null) {
      try {
        kerberosClient.close();
      } catch (Exception e) {
        LOG.warn("Failed to stop the Kerberos ticket refresh for {}", kerberosRealm, e);
      }
      kerberosClient = null;
    }
  }

  private UserGroupInformation initKerberosUgi(
      Map<String, String> properties, Configuration configuration) {
    try {
      KerberosConfig kerberosConfig = new KerberosConfig(properties, configuration);
      KerberosClient client =
          KerberosClient.builder(kerberosConfig.getPrincipalName(), configuration)
              .loginMode(KerberosAuthUtils.LoginMode.RETURN_UGI)
              .refreshCredentials(true)
              .checkIntervalSec(kerberosConfig.getCheckIntervalSec())
              .krb5Conf(Constants.HADOOP_KRB5_CONF, Constants.SECURITY_KRB5_ENV)
              .build();
      String keytabPath =
          String.format(GRAVITINO_KEYTAB_FORMAT, properties.getOrDefault(GRAVITINO_ID_KEY, ""));
      File keytabFile =
          KerberosAuthUtils.saveKeytabFromUri(
              kerberosConfig.getKeytab(),
              new File(keytabPath),
              kerberosConfig.getFetchTimeoutSec(),
              false,
              configuration);
      UserGroupInformation ugi = client.login(keytabFile.getAbsolutePath());
      // login() starts the ticket refresh, so record the client before anything else can fail.
      this.kerberosClient = client;
      this.kerberosRealm = client.getRealm();
      return ugi;
    } catch (IOException e) {
      throw ExceptionMessages.wrap("Failed to login with Kerberos", e);
    }
  }

  private static void useKerberos(Configuration conf) {
    conf.set(
        HADOOP_SECURITY_AUTHENTICATION,
        UserGroupInformation.AuthenticationMethod.KERBEROS.name().toLowerCase(Locale.ROOT));
  }
}

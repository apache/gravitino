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

package org.apache.gravitino.flink.connector.iceberg;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.credential.SupportsCredentials;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.iceberg.rest.auth.AuthProperties;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

class TestGravitinoIcebergCatalogOpen {

  private static final Map<String, String> HIVE_BACKEND_WITH_AWS_IRSA =
      ImmutableMap.of(
          IcebergPropertiesConstants.GRAVITINO_ICEBERG_CATALOG_BACKEND,
          "hive",
          CredentialConstants.CREDENTIAL_PROVIDERS,
          "aws-irsa");

  /** The options of CREATE CATALOG for a REST backend. */
  private static final Map<String, String> CREATE_OPTIONS_OF_A_REST_BACKEND =
      ImmutableMap.of(
          IcebergPropertiesConstants.GRAVITINO_ICEBERG_CATALOG_BACKEND,
          IcebergPropertiesConstants.ICEBERG_CATALOG_BACKEND_REST,
          IcebergPropertiesConstants.GRAVITINO_ICEBERG_CATALOG_URI,
          "http://localhost:9001/iceberg/",
          // Pre-set so that no GravitinoCatalogManager is needed for the REST authentication.
          AuthProperties.AUTH_TYPE,
          "none");

  private static final GravitinoIcebergCatalogFactory FACTORY =
      new GravitinoIcebergCatalogFactory() {
        @Override
        protected AbstractCatalog newCatalog(
            String catalogName,
            String defaultDatabase,
            SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
            PartitionConverter partitionConverter,
            Map<String, String> catalogOptions,
            Map<String, String> icebergCatalogProperties) {
          throw new UnsupportedOperationException("not exercised by this test");
        }
      };

  @Test
  void testOpenAllowsAwsIrsaWhenEffectiveCatalogTypeIsRestWithVendedCredentials() {
    AbstractCatalog innerCatalog = mock(AbstractCatalog.class);
    TestableIcebergCatalog catalog =
        new TestableIcebergCatalog(
            ImmutableMap.of(
                IcebergPropertiesConstants.ICEBERG_CATALOG_TYPE,
                "rest",
                IcebergPropertiesConstants.ICEBERG_ACCESS_DELEGATION,
                IcebergPropertiesConstants.ICEBERG_DATA_ACCESS_VENDED_CREDENTIALS),
            mockGravitinoCatalog(HIVE_BACKEND_WITH_AWS_IRSA),
            innerCatalog);

    assertDoesNotThrow(catalog::open);
    verify(innerCatalog).open();
  }

  @Test
  void testOpenRejectsAwsIrsaWhenEffectiveCatalogTypeIsNotRest() {
    TestableIcebergCatalog catalog =
        new TestableIcebergCatalog(
            ImmutableMap.of(IcebergPropertiesConstants.ICEBERG_CATALOG_TYPE, "hive"),
            mockGravitinoCatalog(HIVE_BACKEND_WITH_AWS_IRSA),
            mock(AbstractCatalog.class));

    assertThrows(CatalogException.class, catalog::open);
  }

  @Test
  void testOpenRejectsAwsIrsaWhenRestBackendHasNoVendedCredentials() {
    TestableIcebergCatalog catalog =
        new TestableIcebergCatalog(
            ImmutableMap.of(IcebergPropertiesConstants.ICEBERG_CATALOG_TYPE, "rest"),
            mockGravitinoCatalog(HIVE_BACKEND_WITH_AWS_IRSA),
            mock(AbstractCatalog.class));

    assertThrows(CatalogException.class, catalog::open);
  }

  @Test
  void testCreateCatalogWithDataAccessGivesTheInnerCatalogTheIcebergName() {
    Map<String, String> options = new HashMap<>(CREATE_OPTIONS_OF_A_REST_BACKEND);
    options.put(
        IcebergPropertiesConstants.GRAVITINO_ICEBERG_DATA_ACCESS,
        IcebergPropertiesConstants.ICEBERG_DATA_ACCESS_VENDED_CREDENTIALS);
    AbstractCatalog innerCatalog = mock(AbstractCatalog.class);
    // During CREATE CATALOG the catalog is not stored in Gravitino yet.
    TestableIcebergCatalog catalog =
        new TestableIcebergCatalog(FACTORY.toIcebergCatalogOptions(options), null, innerCatalog);

    assertDoesNotThrow(catalog::open);

    // The inner catalog gets the data access mode under its Iceberg name only.
    assertEquals(
        IcebergPropertiesConstants.ICEBERG_DATA_ACCESS_VENDED_CREDENTIALS,
        catalog.propertiesGivenToTheInnerCatalog.get(
            IcebergPropertiesConstants.ICEBERG_ACCESS_DELEGATION));
    assertFalse(
        catalog.propertiesGivenToTheInnerCatalog.containsKey(
            IcebergPropertiesConstants.GRAVITINO_ICEBERG_DATA_ACCESS),
        "the Gravitino name is not given to the inner catalog");
    verify(innerCatalog).open();
  }

  @Test
  void testOpenAcceptsAwsIrsaWhenTheCatalogWasStoredWithTheBypassProperty() {
    // The connector used to store data-access of CREATE CATALOG as a bypass property. Loading
    // such a catalog gives data-access to the options of the factory.
    Map<String, String> flinkOptions =
        IcebergPropertiesConverter.INSTANCE.toFlinkCatalogProperties(
            ImmutableMap.of(
                IcebergPropertiesConstants.GRAVITINO_ICEBERG_CATALOG_BACKEND,
                IcebergPropertiesConstants.ICEBERG_CATALOG_BACKEND_REST,
                IcebergPropertiesConstants.GRAVITINO_ICEBERG_CATALOG_URI,
                "http://localhost:9001/iceberg/",
                CatalogPropertiesConverter.FLINK_PROPERTY_PREFIX
                    + IcebergPropertiesConstants.GRAVITINO_ICEBERG_DATA_ACCESS,
                IcebergPropertiesConstants.ICEBERG_DATA_ACCESS_VENDED_CREDENTIALS));
    AbstractCatalog innerCatalog = mock(AbstractCatalog.class);
    // The options of a REST backend need the manager, which passes the authentication on.
    try (MockedConstruction<GravitinoAdminClient> ignored =
        mockConstruction(GravitinoAdminClient.class)) {
      GravitinoCatalogManager manager =
          GravitinoCatalogManager.create("http://127.0.0.1:1", "metalake", ImmutableMap.of());
      try {
        TestableIcebergCatalog catalog =
            new TestableIcebergCatalog(
                FACTORY.toIcebergCatalogOptions(flinkOptions),
                mockGravitinoCatalog(HIVE_BACKEND_WITH_AWS_IRSA),
                innerCatalog);

        assertDoesNotThrow(catalog::open);

        assertEquals(
            IcebergPropertiesConstants.ICEBERG_DATA_ACCESS_VENDED_CREDENTIALS,
            catalog.propertiesGivenToTheInnerCatalog.get(
                IcebergPropertiesConstants.ICEBERG_ACCESS_DELEGATION));
        assertFalse(
            catalog.propertiesGivenToTheInnerCatalog.containsKey(
                IcebergPropertiesConstants.GRAVITINO_ICEBERG_DATA_ACCESS),
            "the Gravitino name is not given to the inner catalog");
        verify(innerCatalog).open();
      } finally {
        manager.close();
      }
    }
  }

  private static Catalog mockGravitinoCatalog(Map<String, String> properties) {
    Catalog gravitinoCatalog = mock(Catalog.class);
    SupportsCredentials supportsCredentials = mock(SupportsCredentials.class);
    when(gravitinoCatalog.properties()).thenReturn(properties);
    when(gravitinoCatalog.supportsCredentials()).thenReturn(supportsCredentials);
    when(supportsCredentials.getCredentials()).thenReturn(new Credential[0]);
    return gravitinoCatalog;
  }

  private static class TestableIcebergCatalog extends GravitinoIcebergCatalog {

    @Nullable private final Catalog gravitinoCatalog;
    private final AbstractCatalog innerCatalog;
    private Map<String, String> propertiesGivenToTheInnerCatalog;

    TestableIcebergCatalog(
        Map<String, String> icebergProperties,
        @Nullable Catalog gravitinoCatalog,
        AbstractCatalog innerCatalog) {
      super(
          "c1",
          "default",
          mock(SchemaAndTablePropertiesConverter.class),
          mock(PartitionConverter.class),
          icebergProperties,
          icebergProperties);
      this.gravitinoCatalog = gravitinoCatalog;
      this.innerCatalog = innerCatalog;
    }

    @Override
    protected Catalog catalog() {
      if (gravitinoCatalog == null) {
        throw new NoSuchCatalogException("The catalog is not stored in Gravitino");
      }
      return gravitinoCatalog;
    }

    @Override
    protected Object createInnerIcebergCatalog(String catalogName, Map<String, String> properties) {
      propertiesGivenToTheInnerCatalog = properties;
      return innerCatalog;
    }

    @Override
    protected CatalogCompat catalogCompat() {
      return mock(CatalogCompat.class);
    }
  }
}

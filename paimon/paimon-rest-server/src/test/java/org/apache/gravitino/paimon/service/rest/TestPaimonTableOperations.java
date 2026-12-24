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
package org.apache.gravitino.paimon.service.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import javax.ws.rs.core.Response;
import org.apache.gravitino.paimon.common.PaimonCatalogWrapper;
import org.apache.gravitino.paimon.service.PaimonCatalogRequest;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.RESTApi;
import org.apache.paimon.rest.responses.GetTableResponse;
import org.apache.paimon.rest.responses.GetTagResponse;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.TimeUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests the table properties and tag metadata returned to REST writers. */
class TestPaimonTableOperations {
  private final PaimonCatalogRequest catalogs = mock(PaimonCatalogRequest.class);
  private final PaimonTableOperations operations = new PaimonTableOperations(catalogs);

  @Test
  void testWriterPrefixDoesNotChangeNativeSchema(@TempDir Path warehouse) throws Exception {
    Identifier id = Identifier.create("db", "events");
    String key = CoreOptions.DATA_FILE_PREFIX.key();
    Options options = Options.fromMap(Map.of("warehouse", warehouse.toUri().toString()));
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("sales", options)) {
      when(catalogs.getTableWrapper("sales", id)).thenReturn(wrapper);
      wrapper.createDatabase("db", Map.of());
      wrapper.createTable(
          id, Schema.newBuilder().column("id", DataTypes.INT()).option(key, "part-").build());
      String expected = "part-" + wrapper.getTable(id).id() + "-";
      try (Response response = operations.loadTable("sales/", "db", "events")) {
        GetTableResponse loaded =
            RESTApi.fromJson((String) response.getEntity(), GetTableResponse.class);
        assertEquals(expected, loaded.getSchema().options().get(key));
      }
      assertEquals("part-", wrapper.getFileTable(id).options().get(key));
    }
  }

  @Test
  void testTagRetentionPreservesSubMillisecondPrecision() throws Exception {
    PaimonCatalogWrapper wrapper = mock(PaimonCatalogWrapper.class);
    when(catalogs.getCatalogWrapper("sales")).thenReturn(wrapper);
    Tag tag = mock(Tag.class);
    Duration retention = Duration.ofSeconds(1).plusNanos(500);
    when(tag.getTagTimeRetained()).thenReturn(retention);
    when(wrapper.getTag(Identifier.create("db", "events"), "daily")).thenReturn(tag);
    try (Response response = operations.loadTag("sales/", "db", "events", "daily")) {
      GetTagResponse loaded = RESTApi.fromJson((String) response.getEntity(), GetTagResponse.class);
      assertEquals(retention, TimeUtils.parseDuration(loaded.tagTimeRetained()));
    }
  }
}

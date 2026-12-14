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
package org.apache.gravitino.flink.connector.integration.test.catalog;

import org.apache.flink.table.catalog.listener.CatalogModificationListener;
import org.apache.flink.table.catalog.listener.CatalogModificationListenerFactory;

/** Discovers a listener whose creation fails, so that session setup fails after discovery. */
public class FailingCatalogModificationListenerFactory
    implements CatalogModificationListenerFactory {
  static final String IDENTIFIER = "gravitino-test-failing-listener";
  static final String MESSAGE = "Gravitino test listener creation failed";

  /** Returns the listener identifier used in the test configuration. */
  @Override
  public String factoryIdentifier() {
    return IDENTIFIER;
  }

  /** Always fails to create the listener. */
  @Override
  public CatalogModificationListener createListener(Context context) {
    throw new IllegalStateException(MESSAGE);
  }
}

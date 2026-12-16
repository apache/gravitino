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
package org.apache.gravitino.connector.authorization;

import java.io.Closeable;
import org.apache.gravitino.connector.CatalogDropAware;

/**
 * Authorization operations plugin interfaces. <br>
 * Notice: Because each interface function needs to perform multiple steps in the underlying
 * permission system, the implementation method of these function interface must be idempotent.
 *
 * <p>Plugins that need to clean up external state after a committed catalog deletion can implement
 * {@link CatalogDropAware}. The catalog removal passed to {@code onMetadataUpdated} is a pre-drop
 * notification and the drop may still fail. Closing the plugin can also mean reload or shutdown.
 * Drop callbacks should be quick and idempotent since each server can have its own plugin.
 */
public interface AuthorizationPlugin
    extends UserGroupAuthorizationPlugin,
        RoleAuthorizationPlugin,
        MetadataAuthorizationPlugin,
        Closeable {}

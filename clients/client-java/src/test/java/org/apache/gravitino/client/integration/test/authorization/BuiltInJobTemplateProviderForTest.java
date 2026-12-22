/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *  http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.client.integration.test.authorization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.List;
import org.apache.gravitino.job.JobTemplate;
import org.apache.gravitino.job.JobTemplateProvider;
import org.apache.gravitino.job.ShellJobTemplate;

/**
 * Supplies a built-in job template to an embedded test server, which has no gravitino-jobs JAR in
 * its auxlib directory and so discovers job template providers on the test classpath.
 *
 * <p>This provider is registered for the whole client-java test classpath, so it supplies its
 * template only while {@link #ENABLED_PROPERTY} is set to {@code true}. A test that needs the
 * template sets the property before it creates its metalake and clears it when it finishes, so
 * metalakes created by other integration tests get no extra built-in job template.
 */
public class BuiltInJobTemplateProviderForTest implements JobTemplateProvider {

  /** The system property that turns this provider on. */
  public static final String ENABLED_PROPERTY = "gravitino.test.builtInJobTemplateProvider.enabled";

  /** The name of the built-in job template that this provider supplies. */
  public static final String TEMPLATE_NAME = BUILTIN_NAME_PREFIX + "authorization-it";

  @Override
  public List<? extends JobTemplate> jobTemplates() {
    if (!Boolean.getBoolean(ENABLED_PROPERTY)) {
      return ImmutableList.of();
    }

    return ImmutableList.of(
        ShellJobTemplate.builder()
            .withName(TEMPLATE_NAME)
            .withComment("Built-in job template for authorization integration tests")
            .withExecutable("/bin/echo")
            .withCustomFields(ImmutableMap.of(PROPERTY_VERSION_KEY, "v1"))
            .build());
  }
}

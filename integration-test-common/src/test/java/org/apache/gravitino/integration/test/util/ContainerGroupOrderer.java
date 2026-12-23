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
package org.apache.gravitino.integration.test.util;

import java.util.Comparator;
import org.junit.jupiter.api.ClassDescriptor;
import org.junit.jupiter.api.ClassOrderer;
import org.junit.jupiter.api.ClassOrdererContext;

/**
 * Orders test classes by {@link ContainerGroup}, lowest group first, then by class name, so the
 * order is the same on every file system. Classes without a group run last, so in a module whose
 * last group uses the container shared with later test tasks, give every class a group. Enable it
 * for a test task with the {@code junit.jupiter.testclass.order.default} system property.
 */
public class ContainerGroupOrderer implements ClassOrderer {

  static final int NO_GROUP = Integer.MAX_VALUE;

  @Override
  public void orderClasses(ClassOrdererContext context) {
    context
        .getClassDescriptors()
        .sort(
            Comparator.comparingInt(ContainerGroupOrderer::groupOf)
                .thenComparing(descriptor -> descriptor.getTestClass().getName()));
  }

  static int groupOf(ClassDescriptor descriptor) {
    return descriptor
        .findAnnotation(ContainerGroup.class)
        .map(ContainerGroup::value)
        .orElse(NO_GROUP);
  }
}

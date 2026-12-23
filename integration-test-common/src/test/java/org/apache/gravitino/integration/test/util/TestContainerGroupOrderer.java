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

import java.lang.annotation.Annotation;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.ClassDescriptor;
import org.junit.jupiter.api.ClassOrdererContext;
import org.junit.jupiter.api.Test;
import org.junit.platform.commons.support.AnnotationSupport;

public class TestContainerGroupOrderer {

  @ContainerGroup(2)
  static class Hive3 {}

  static class Hive3WithCatalog extends Hive3 {}

  @ContainerGroup(3)
  static class Hive3WithS3 extends Hive3 {}

  @ContainerGroup(1)
  static class Hive2 {}

  @ContainerGroup(1)
  static class AnotherHive2 {}

  static class NoGroup {}

  @Test
  void testOrdersByGroupThenName() {
    List<Class<?>> ordered =
        order(
            NoGroup.class,
            Hive3WithS3.class,
            Hive3WithCatalog.class,
            Hive2.class,
            Hive3.class,
            AnotherHive2.class);

    Assertions.assertEquals(
        Arrays.asList(
            AnotherHive2.class,
            Hive2.class,
            Hive3.class,
            Hive3WithCatalog.class,
            Hive3WithS3.class,
            NoGroup.class),
        ordered);
  }

  @Test
  void testSubclassInheritsAndOverridesGroup() {
    Assertions.assertEquals(
        2, ContainerGroupOrderer.groupOf(new Descriptor(Hive3WithCatalog.class)));
    Assertions.assertEquals(3, ContainerGroupOrderer.groupOf(new Descriptor(Hive3WithS3.class)));
    Assertions.assertEquals(
        ContainerGroupOrderer.NO_GROUP,
        ContainerGroupOrderer.groupOf(new Descriptor(NoGroup.class)));
  }

  private static List<Class<?>> order(Class<?>... classes) {
    List<ClassDescriptor> descriptors =
        Arrays.stream(classes)
            .map(Descriptor::new)
            .collect(Collectors.toCollection(ArrayList::new));
    new ContainerGroupOrderer()
        .orderClasses(
            new ClassOrdererContext() {
              @Override
              public List<? extends ClassDescriptor> getClassDescriptors() {
                return descriptors;
              }

              @Override
              public Optional<String> getConfigurationParameter(String key) {
                return Optional.empty();
              }
            });
    return descriptors.stream().map(ClassDescriptor::getTestClass).collect(Collectors.toList());
  }

  private static class Descriptor implements ClassDescriptor {
    private final Class<?> testClass;

    Descriptor(Class<?> testClass) {
      this.testClass = testClass;
    }

    @Override
    public Class<?> getTestClass() {
      return testClass;
    }

    @Override
    public String getDisplayName() {
      return testClass.getSimpleName();
    }

    @Override
    public boolean isAnnotated(Class<? extends Annotation> annotationType) {
      return AnnotationSupport.isAnnotated(testClass, annotationType);
    }

    @Override
    public <A extends Annotation> Optional<A> findAnnotation(Class<A> annotationType) {
      return AnnotationSupport.findAnnotation(testClass, annotationType);
    }

    @Override
    public <A extends Annotation> List<A> findRepeatableAnnotations(Class<A> annotationType) {
      return AnnotationSupport.findRepeatableAnnotations(testClass, annotationType);
    }
  }
}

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
package org.apache.gravitino.client;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.exceptions.CatalogNotInUseException;
import org.apache.gravitino.exceptions.IllegalRoleException;
import org.apache.gravitino.exceptions.LookupTooBroadException;
import org.apache.gravitino.exceptions.MetalakeNotInUseException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.ServiceUnavailableException;
import org.apache.gravitino.exceptions.TermAlreadyExistsException;
import org.apache.gravitino.exceptions.TermVersionConflictException;
import org.apache.gravitino.exceptions.UnapprovedTermException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Tests REST error handling for cross-cutting error codes. */
public class TestErrorHandlers {

  @Test
  public void testPolicyErrorHandlerKeepsIllegalRoleException() {
    Consumer<ErrorResponse> handler = ErrorHandlers.policyErrorHandler();

    IllegalRoleException missingRole =
        Assertions.assertThrows(
            IllegalRoleException.class,
            () ->
                handler.accept(
                    ErrorResponse.illegalArguments(
                        IllegalRoleException.class.getSimpleName(), "no role analyst", null)));
    Assertions.assertTrue(missingRole.getMessage().contains("no role analyst"));

    IllegalArgumentException other =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> handler.accept(ErrorResponse.illegalArguments("bad content")));
    Assertions.assertEquals(IllegalArgumentException.class, other.getClass());
  }

  @Test
  public void testGlossaryErrorHandler() {
    Consumer<ErrorResponse> handler = ErrorHandlers.glossaryErrorHandler();

    Assertions.assertThrows(
        LookupTooBroadException.class,
        () ->
            handler.accept(
                ErrorResponse.illegalArguments(
                    LookupTooBroadException.class.getSimpleName(), "too broad %s", null)));
    Assertions.assertThrows(
        NoSuchTermException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(NoSuchTermException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        TermAlreadyExistsException.class,
        () ->
            handler.accept(
                ErrorResponse.alreadyExists(
                    TermAlreadyExistsException.class.getSimpleName(), "exists")));
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () ->
            handler.accept(
                ErrorResponse.optimisticLockConflict(
                    TermVersionConflictException.class.getSimpleName(), "conflict", null)));
    Assertions.assertThrows(
        UnapprovedTermException.class,
        () ->
            handler.accept(
                ErrorResponse.unsupportedOperation(
                    "unapproved", new UnapprovedTermException("term1"))));
    Assertions.assertThrows(
        CatalogNotInUseException.class,
        () ->
            handler.accept(
                ErrorResponse.notInUse(
                    CatalogNotInUseException.class.getSimpleName(), "catalog not in use", null)));
    Assertions.assertThrows(
        MetalakeNotInUseException.class,
        () ->
            handler.accept(
                ErrorResponse.notInUse(
                    MetalakeNotInUseException.class.getSimpleName(), "metalake not in use", null)));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testServiceUnavailableAcrossHandlers() throws ReflectiveOperationException {
    ErrorResponse response =
        ErrorResponse.serviceUnavailable("secret provider 'vault' is unavailable");
    List<Method> factories =
        Arrays.stream(ErrorHandlers.class.getDeclaredMethods())
            .filter(method -> Modifier.isPublic(method.getModifiers()))
            .filter(method -> Modifier.isStatic(method.getModifiers()))
            .filter(method -> method.getName().endsWith("ErrorHandler"))
            .filter(method -> method.getParameterCount() == 0)
            .filter(method -> Consumer.class.isAssignableFrom(method.getReturnType()))
            .collect(Collectors.toList());
    Assertions.assertFalse(factories.isEmpty());

    for (Method factory : factories) {
      Consumer<ErrorResponse> handler = (Consumer<ErrorResponse>) factory.invoke(null);
      ServiceUnavailableException exception =
          Assertions.assertThrows(
              ServiceUnavailableException.class, () -> handler.accept(response), factory.getName());
      Assertions.assertEquals(
          "secret provider 'vault' is unavailable", exception.getMessage(), factory.getName());
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testOptimisticLockConflictAcrossHandlers() throws ReflectiveOperationException {
    ErrorResponse response =
        ErrorResponse.optimisticLockConflict(
            OptimisticLockException.class.getSimpleName(), "Concurrent update", null);
    List<Method> factories =
        Arrays.stream(ErrorHandlers.class.getDeclaredMethods())
            .filter(method -> Modifier.isPublic(method.getModifiers()))
            .filter(method -> Modifier.isStatic(method.getModifiers()))
            .filter(method -> method.getName().endsWith("ErrorHandler"))
            .filter(method -> method.getParameterCount() == 0)
            .filter(method -> Consumer.class.isAssignableFrom(method.getReturnType()))
            .collect(Collectors.toList());
    Assertions.assertFalse(factories.isEmpty());

    for (Method factory : factories) {
      Consumer<ErrorResponse> handler = (Consumer<ErrorResponse>) factory.invoke(null);
      OptimisticLockException exception =
          Assertions.assertThrows(
              OptimisticLockException.class, () -> handler.accept(response), factory.getName());
      Assertions.assertEquals("Concurrent update", exception.getMessage(), factory.getName());
    }
  }
}

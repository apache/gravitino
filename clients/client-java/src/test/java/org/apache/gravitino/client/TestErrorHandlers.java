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
import org.apache.gravitino.exceptions.AlreadyExistsException;
import org.apache.gravitino.exceptions.CatalogNotInUseException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.IllegalRoleException;
import org.apache.gravitino.exceptions.InUseException;
import org.apache.gravitino.exceptions.LookupTooBroadException;
import org.apache.gravitino.exceptions.MetalakeNotInUseException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchDomainException;
import org.apache.gravitino.exceptions.NoSuchFilesetException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchModelException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.exceptions.NoSuchTopicException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.NotInUseException;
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

    IllegalArgumentException illegalArg =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> handler.accept(ErrorResponse.illegalArguments("bad arg")));
    Assertions.assertTrue(illegalArg.getMessage().contains("bad arg"));

    Assertions.assertThrows(
        NoSuchDomainException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(NoSuchDomainException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        NoSuchMetalakeException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(NoSuchMetalakeException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        NoSuchMetadataObjectException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(
                    NoSuchMetadataObjectException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        NoSuchCatalogException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(NoSuchCatalogException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        NoSuchSchemaException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(NoSuchSchemaException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        NoSuchTableException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(NoSuchTableException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        NoSuchViewException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(NoSuchViewException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        NoSuchFilesetException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(NoSuchFilesetException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        NoSuchTopicException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(NoSuchTopicException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        NoSuchModelException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(NoSuchModelException.class.getSimpleName(), "missing")));
    Assertions.assertThrows(
        NoSuchSemanticModelException.class,
        () ->
            handler.accept(
                ErrorResponse.notFound(
                    NoSuchSemanticModelException.class.getSimpleName(), "missing")));
    NotFoundException notFound =
        Assertions.assertThrows(
            NotFoundException.class,
            () -> handler.accept(ErrorResponse.notFound("OtherNotFound", "other missing")));
    Assertions.assertTrue(notFound.getMessage().contains("other missing"));

    Assertions.assertThrows(
        AlreadyExistsException.class,
        () -> handler.accept(ErrorResponse.alreadyExists("OtherExists", "dup")));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () ->
            handler.accept(
                ErrorResponse.unsupportedOperation(
                    "unsupported", new UnsupportedOperationException("unsupported"))));
    Assertions.assertThrows(
        ForbiddenException.class, () -> handler.accept(ErrorResponse.forbidden("forbidden", null)));
    Assertions.assertThrows(
        NotInUseException.class,
        () -> handler.accept(ErrorResponse.notInUse("OtherNotInUse", "not in use", null)));
    Assertions.assertThrows(
        InUseException.class,
        () -> handler.accept(ErrorResponse.inUse("OtherInUse", "in use", null)));
    Assertions.assertThrows(
        RuntimeException.class,
        () -> handler.accept(ErrorResponse.internalError("internal failure")));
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

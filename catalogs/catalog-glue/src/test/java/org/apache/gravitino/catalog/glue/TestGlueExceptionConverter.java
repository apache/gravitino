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
package org.apache.gravitino.catalog.glue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.ServiceUnavailableException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.glue.model.AccessDeniedException;
import software.amazon.awssdk.services.glue.model.AlreadyExistsException;
import software.amazon.awssdk.services.glue.model.ConcurrentModificationException;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.GlueException;
import software.amazon.awssdk.services.glue.model.InternalServiceException;
import software.amazon.awssdk.services.glue.model.InvalidInputException;
import software.amazon.awssdk.services.glue.model.OperationTimeoutException;
import software.amazon.awssdk.services.glue.model.ThrottlingException;
import software.amazon.awssdk.services.glue.model.ValidationException;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** Tests for {@link GlueExceptionConverter}. */
public class TestGlueExceptionConverter {

  private static final String IAM_MESSAGE =
      "User: arn:aws:iam::123456789012:user/gravitino is not authorized to perform: "
          + "glue:CreateDatabase on resource: "
          + "arn:aws:glue:us-east-2:123456789012:database/drop_me3 "
          + "because no identity-based policy allows the glue:CreateDatabase action";

  @Test
  public void testIsCredentialFailureMatchesChainExhaustedMessage() {
    SdkClientException e =
        SdkClientException.create(
            "Unable to load credentials from any of the providers in the chain "
                + "AwsCredentialsProviderChain(...)");

    assertTrue(GlueExceptionConverter.isCredentialFailure(e));
  }

  @Test
  public void testIsCredentialFailureRejectsUnrelatedMessage() {
    SdkClientException e = SdkClientException.create("connection refused");

    assertFalse(GlueExceptionConverter.isCredentialFailure(e));
  }

  @Test
  public void testIsCredentialFailureRejectsNullMessage() {
    SdkClientException e = SdkClientException.builder().message(null).build();

    assertFalse(GlueExceptionConverter.isCredentialFailure(e));
  }

  @Test
  public void testIsAuthenticationFailureMatchesAwsErrorCode() {
    GlueException e = invalidCredentialsException();

    assertTrue(GlueExceptionConverter.isAuthenticationFailure(e));
  }

  @Test
  public void testIsAuthenticationFailureRejectsAuthorizationError() {
    AccessDeniedException e =
        AccessDeniedException.builder()
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDeniedException").build())
            .build();

    assertFalse(GlueExceptionConverter.isAuthenticationFailure(e));
  }

  @Test
  public void testToCredentialExceptionIncludesContextAndPropertyNames() {
    SdkClientException cause =
        SdkClientException.create("Unable to load credentials from any of the providers");

    RuntimeException ex = GlueExceptionConverter.toCredentialException(cause, "table mydb.mytbl");

    assertEquals(cause, ex.getCause());
    assertTrue(ex.getMessage().contains("table mydb.mytbl"));
    assertTrue(ex.getMessage().contains(GlueConstants.AWS_ACCESS_KEY_ID));
    assertTrue(ex.getMessage().contains(GlueConstants.AWS_SECRET_ACCESS_KEY));
  }

  @Test
  public void testRejectedCredentialsIncludePropertyNamesAndAwsError() {
    GlueException cause = invalidCredentialsException();

    RuntimeException converted = GlueExceptionConverter.toSchemaException(cause, "listing schemas");

    assertInstanceOf(ForbiddenException.class, converted);
    assertInstanceOf(
        ForbiddenException.class, GlueExceptionConverter.toTableException(cause, "table t"));
    assertSame(cause, converted.getCause());
    assertTrue(converted.getMessage().contains(GlueConstants.AWS_ACCESS_KEY_ID));
    assertTrue(converted.getMessage().contains(GlueConstants.AWS_SECRET_ACCESS_KEY));
    assertTrue(converted.getMessage().contains("UnrecognizedClientException"));
  }

  @Test
  public void testSchemaAccessDeniedKeepsAwsMessage() {
    AccessDeniedException e =
        AccessDeniedException.builder()
            .message(IAM_MESSAGE)
            .awsErrorDetails(
                AwsErrorDetails.builder()
                    .errorCode("AccessDeniedException")
                    .errorMessage(IAM_MESSAGE)
                    .build())
            .build();

    RuntimeException converted = GlueExceptionConverter.toSchemaException(e, "schema drop_me");

    assertInstanceOf(ForbiddenException.class, converted);
    assertSame(e, converted.getCause());
    String message = converted.getMessage();
    assertTrue(message.contains("schema drop_me"), message);
    assertTrue(message.contains("[AccessDeniedException] "), message);
    assertTrue(message.contains("glue:CreateDatabase"), message);
    assertTrue(message.contains("database/drop_me3"), message);
  }

  @Test
  public void testTableAccessDeniedKeepsAwsMessage() {
    AccessDeniedException e =
        AccessDeniedException.builder()
            .message(IAM_MESSAGE)
            .awsErrorDetails(
                AwsErrorDetails.builder()
                    .errorCode("AccessDeniedException")
                    .errorMessage(IAM_MESSAGE)
                    .build())
            .build();

    RuntimeException converted = GlueExceptionConverter.toTableException(e, "table ctas_test");

    assertInstanceOf(ForbiddenException.class, converted);
    assertSame(e, converted.getCause());
    String message = converted.getMessage();
    assertTrue(message.contains("table ctas_test"), message);
    assertTrue(message.contains("AccessDeniedException"), message);
    assertTrue(message.contains("glue:CreateDatabase"), message);
  }

  @Test
  public void testErrorMessageAloneIsSurfaced() {
    GlueException e =
        (GlueException)
            GlueException.builder()
                .awsErrorDetails(
                    AwsErrorDetails.builder().errorMessage("throttled by Glue").build())
                .build();

    RuntimeException converted = GlueExceptionConverter.toSchemaException(e, "schema db6a");

    assertTrue(converted.getMessage().contains("schema db6a"), converted.getMessage());
    assertTrue(converted.getMessage().contains("throttled by Glue"), converted.getMessage());
  }

  @Test
  public void testErrorCodeAloneIsSurfaced() {
    GlueException e =
        (GlueException)
            GlueException.builder()
                .awsErrorDetails(
                    AwsErrorDetails.builder().errorCode("InternalServiceException").build())
                .build();

    RuntimeException converted = GlueExceptionConverter.toSchemaException(e, "schema db6a");

    assertTrue(
        converted.getMessage().contains("[InternalServiceException]"), converted.getMessage());
  }

  @Test
  public void testFallsBackToExceptionMessageWithoutAwsErrorDetails() {
    GlueException e = (GlueException) GlueException.builder().message("connection reset").build();

    RuntimeException converted = GlueExceptionConverter.toSchemaException(e, "schema db6a");

    assertTrue(converted.getMessage().contains("schema db6a"), converted.getMessage());
    assertTrue(converted.getMessage().contains("connection reset"), converted.getMessage());
  }

  @Test
  public void testFallsBackWhenAwsErrorDetailsAreBlank() {
    GlueException e =
        (GlueException)
            GlueException.builder()
                .message("connection reset")
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("").errorMessage("").build())
                .build();

    RuntimeException converted = GlueExceptionConverter.toSchemaException(e, "schema db6a");

    assertTrue(converted.getMessage().contains("connection reset"), converted.getMessage());
  }

  @Test
  public void testFallsBackToExceptionTypeWithoutAnyMessage() {
    GlueException e = (GlueException) GlueException.builder().build();

    RuntimeException converted = GlueExceptionConverter.toSchemaException(e, "schema db6a");

    assertTrue(converted.getMessage().contains("GlueException"), converted.getMessage());
  }

  @Test
  public void testRecognisedExceptionsKeepTheirMapping() {
    EntityNotFoundException notFound = EntityNotFoundException.builder().message("gone").build();
    AlreadyExistsException exists = AlreadyExistsException.builder().message("dup").build();
    InvalidInputException invalid = InvalidInputException.builder().message("bad name").build();

    assertInstanceOf(
        NoSuchSchemaException.class,
        GlueExceptionConverter.toSchemaException(notFound, "schema db6a"));
    assertInstanceOf(
        SchemaAlreadyExistsException.class,
        GlueExceptionConverter.toSchemaException(exists, "schema db6a"));
    assertInstanceOf(
        IllegalArgumentException.class,
        GlueExceptionConverter.toSchemaException(invalid, "schema db6a"));

    assertInstanceOf(
        NoSuchTableException.class,
        GlueExceptionConverter.toTableException(notFound, "table ctas_test"));
    assertInstanceOf(
        TableAlreadyExistsException.class,
        GlueExceptionConverter.toTableException(exists, "table ctas_test"));
    assertInstanceOf(
        IllegalArgumentException.class,
        GlueExceptionConverter.toTableException(invalid, "table ctas_test"));
  }

  private static GlueException invalidCredentialsException() {
    return (GlueException)
        GlueException.builder()
            .message("The security token included in the request is invalid")
            .awsErrorDetails(
                AwsErrorDetails.builder()
                    .errorCode("UnrecognizedClientException")
                    .errorMessage("The security token included in the request is invalid")
                    .build())
            .build();
  }

  @Test
  public void testIcebergForbiddenWithNonGlueCauseStaysForbidden() {
    AwsServiceException s3Denial =
        AwsServiceException.builder()
            .message("Access Denied")
            .statusCode(403)
            .awsErrorDetails(
                AwsErrorDetails.builder()
                    .serviceName("S3")
                    .errorCode("AccessDenied")
                    .errorMessage("Access Denied")
                    .build())
            .build();
    RuntimeException raw =
        new org.apache.iceberg.exceptions.ForbiddenException(
            s3Denial, "Cannot commit db.t because S3 denied access");

    RuntimeException converted = GlueExceptionConverter.toIcebergException(raw, "table t");

    assertInstanceOf(ForbiddenException.class, converted);
    assertTrue(converted.getMessage().contains("Access Denied"), converted.getMessage());
  }

  @Test
  public void testIcebergRawGlueNotFoundIsNotFound() {
    RuntimeException raw =
        new RuntimeException(
            EntityNotFoundException.builder().message("Database db not found").build());

    assertInstanceOf(
        NotFoundException.class, GlueExceptionConverter.toIcebergException(raw, "table t"));
  }

  @Test
  public void testIcebergRenameOntoExistingTableIsAlreadyExists() {
    RuntimeException raw =
        new RuntimeException(
            AlreadyExistsException.builder()
                .message("Table already exists.")
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("AlreadyExistsException")
                        .errorMessage("Table already exists.")
                        .build())
                .build());

    assertInstanceOf(
        TableAlreadyExistsException.class,
        GlueExceptionConverter.toIcebergException(raw, "altering table t1"));
  }

  @Test
  public void testIcebergMissingNamespaceIsNoSuchSchema() {
    RuntimeException converted =
        GlueExceptionConverter.toIcebergException(
            new org.apache.iceberg.exceptions.NoSuchNamespaceException(
                "Cannot rename db.t to nodb.t because namespace nodb does not exist"),
            "altering table t");

    assertInstanceOf(NoSuchSchemaException.class, converted);
  }

  @Test
  public void testIcebergForbiddenKeepsAwsDenialWithoutCatalogName() {
    AccessDeniedException denial =
        AccessDeniedException.builder()
            .message(IAM_MESSAGE)
            .awsErrorDetails(
                AwsErrorDetails.builder()
                    .errorCode("AccessDeniedException")
                    .errorMessage(IAM_MESSAGE)
                    .build())
            .build();
    RuntimeException raw =
        new org.apache.iceberg.exceptions.ForbiddenException(
            denial,
            "Cannot commit %s.db.t because Glue cannot access the requested resources",
            GlueIcebergTableHelper.ICEBERG_CATALOG_NAME);

    RuntimeException converted = GlueExceptionConverter.toIcebergException(raw, "table t");

    assertInstanceOf(ForbiddenException.class, converted);
    assertTrue(converted.getMessage().contains("glue:CreateDatabase"), converted.getMessage());
    assertFalse(
        converted.getMessage().contains(GlueIcebergTableHelper.ICEBERG_CATALOG_NAME),
        converted.getMessage());
  }

  @Test
  public void testIcebergValidationUnderCommitFailureIsIllegalArgument() {
    RuntimeException raw =
        new org.apache.iceberg.exceptions.CommitStateUnknownException(
            new org.apache.iceberg.exceptions.ValidationException(
                "Invalid S3 URI, cannot determine scheme: /tmp/wh/db/t/metadata/0.json"));

    RuntimeException converted = GlueExceptionConverter.toIcebergException(raw, "table t");

    assertInstanceOf(IllegalArgumentException.class, converted);
    assertTrue(converted.getMessage().contains("/tmp/wh/db/t"), converted.getMessage());
  }

  @Test
  public void testIcebergCommitStateUnknownIsNotConnectionFailure() {
    RuntimeException raw =
        new org.apache.iceberg.exceptions.CommitStateUnknownException(
            SdkClientException.create("Read timed out"));

    RuntimeException converted = GlueExceptionConverter.toIcebergException(raw, "table t");

    assertFalse(converted instanceof ConnectionFailedException, converted.toString());
    assertTrue(converted.getMessage().contains("commit state is unknown"), converted.getMessage());
    assertTrue(converted.getMessage().contains("Read timed out"), converted.getMessage());
  }

  @Test
  public void testIcebergConcurrentCommitIsConflict() {
    RuntimeException raw =
        new org.apache.iceberg.exceptions.CommitFailedException(
            ConcurrentModificationException.builder().message("concurrent update").build(),
            "Cannot commit db.t because Glue detected concurrent update");

    assertInstanceOf(
        OptimisticLockException.class, GlueExceptionConverter.toIcebergException(raw, "table t"));
  }

  @Test
  public void testIcebergNotFoundIsNotFound() {
    RuntimeException raw =
        new org.apache.iceberg.exceptions.NotFoundException(
            EntityNotFoundException.builder().message("Database db not found").build(),
            "Cannot commit db.t because Glue cannot find the requested entity");

    assertInstanceOf(
        NotFoundException.class, GlueExceptionConverter.toIcebergException(raw, "table t"));
  }

  @Test
  public void testIcebergAlreadyExistsIsTableAlreadyExists() {
    RuntimeException converted =
        GlueExceptionConverter.toIcebergException(
            new org.apache.iceberg.exceptions.AlreadyExistsException(
                "Table already exists: %s.db.t", GlueIcebergTableHelper.ICEBERG_CATALOG_NAME),
            "table t");

    assertInstanceOf(TableAlreadyExistsException.class, converted);
    assertFalse(
        converted.getMessage().contains(GlueIcebergTableHelper.ICEBERG_CATALOG_NAME),
        converted.getMessage());
  }

  @Test
  public void testIcebergThrottlingCauseIsServiceUnavailable() {
    RuntimeException raw =
        new RuntimeException(ThrottlingException.builder().message("Rate exceeded").build());

    assertInstanceOf(
        ServiceUnavailableException.class,
        GlueExceptionConverter.toIcebergException(raw, "table t"));
  }

  @Test
  public void testIcebergUnknownFailureFallsBackWithoutNullMessage() {
    RuntimeException converted =
        GlueExceptionConverter.toIcebergException(new IllegalStateException(), "table t");

    assertEquals(RuntimeException.class, converted.getClass());
    assertTrue(converted.getMessage().contains("IllegalStateException"), converted.getMessage());
    assertFalse(converted.getMessage().contains("null"), converted.getMessage());
  }

  @Test
  public void testUnmodeledThrottlingStatusIsServiceUnavailable() {
    GlueException tooMany =
        (GlueException)
            GlueException.builder()
                .message("Too many requests")
                .statusCode(429)
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("TooManyRequestsException")
                        .errorMessage("Too many requests")
                        .build())
                .build();

    assertInstanceOf(
        ServiceUnavailableException.class,
        GlueExceptionConverter.toClientException(tooMany, "table t", null));
  }

  @Test
  public void testTransientGlueFailuresAreServiceUnavailable() {
    GlueException internal =
        (GlueException)
            InternalServiceException.builder()
                .message("Internal service error")
                .statusCode(500)
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("InternalServiceException")
                        .errorMessage("Internal service error")
                        .build())
                .build();
    GlueException timeout =
        (GlueException)
            OperationTimeoutException.builder()
                .message("The operation timed out")
                .statusCode(400)
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("OperationTimeoutException")
                        .errorMessage("The operation timed out")
                        .build())
                .build();
    // Without the details of the response the type of the failure alone decides.
    GlueException bareInternal = (GlueException) InternalServiceException.builder().build();
    GlueException bareTimeout = (GlueException) OperationTimeoutException.builder().build();

    assertTransientFailure(internal, "Internal service error");
    assertTransientFailure(timeout, "The operation timed out");
    assertTransientFailure(bareInternal, "InternalServiceException");
    assertTransientFailure(bareTimeout, "OperationTimeoutException");
  }

  private static void assertTransientFailure(GlueException failure, String awsText) {
    RuntimeException converted = GlueExceptionConverter.toClientException(failure, "table t", null);

    assertInstanceOf(ServiceUnavailableException.class, converted);
    assertSame(failure, converted.getCause());
    assertTrue(converted.getMessage().contains("table t"), converted.getMessage());
    assertTrue(converted.getMessage().contains("could not serve"), converted.getMessage());
    assertTrue(converted.getMessage().contains("can be retried"), converted.getMessage());
    assertTrue(converted.getMessage().contains(awsText), converted.getMessage());
    // toGenericException, toTableException and toSchemaException pick it up as well.
    assertInstanceOf(
        ServiceUnavailableException.class,
        GlueExceptionConverter.toGenericException(failure, "table t", null));
    assertInstanceOf(
        ServiceUnavailableException.class,
        GlueExceptionConverter.toTableException(failure, "table t"));
    assertInstanceOf(
        ServiceUnavailableException.class,
        GlueExceptionConverter.toSchemaException(failure, "schema s"));
    // So does the conversion of a failure raised by the Iceberg SDK: as it is, wrapped in
    // another exception, and wrapped in a failed commit.
    assertInstanceOf(
        ServiceUnavailableException.class,
        GlueExceptionConverter.toIcebergException(new RuntimeException(failure), "table t"));
    assertInstanceOf(
        ServiceUnavailableException.class,
        GlueExceptionConverter.toIcebergException(failure, "table t"));
    assertInstanceOf(
        ServiceUnavailableException.class,
        GlueExceptionConverter.toIcebergException(
            new CommitFailedException(failure, "Cannot commit %s", "table t"), "table t"));
  }

  @Test
  public void testUnmodeledServerErrorStatusIsServiceUnavailable() {
    for (int status : new int[] {500, 502, 503, 504}) {
      GlueException serverError =
          (GlueException)
              GlueException.builder().message("Server error").statusCode(status).build();

      RuntimeException converted =
          GlueExceptionConverter.toClientException(serverError, "table t", null);

      assertInstanceOf(ServiceUnavailableException.class, converted, "status " + status);
      assertTrue(converted.getMessage().contains("can be retried"), converted.getMessage());
    }
  }

  @Test
  public void testOtherGlueFailuresStayUntyped() {
    GlueException clientError =
        (GlueException) GlueException.builder().message("Something else").statusCode(400).build();

    RuntimeException converted =
        GlueExceptionConverter.toGenericException(clientError, "table t", null);

    assertEquals(RuntimeException.class, converted.getClass());
    assertTrue(converted.getMessage().contains("Glue error: table t"), converted.getMessage());
  }

  @Test
  public void testTypedGlueFailuresKeepTheirConversionWithAServerErrorStatus() {
    // The status alone does not turn a failure the converter knows into a transient one: every
    // conversion that comes before it keeps its own result, whatever status the failure carries.
    GlueException concurrent =
        (GlueException)
            ConcurrentModificationException.builder().message("changed").statusCode(500).build();
    GlueException invalid =
        (GlueException) InvalidInputException.builder().message("bad").statusCode(500).build();
    GlueException validation =
        (GlueException) ValidationException.builder().message("bad").statusCode(500).build();
    GlueException denied =
        (GlueException) AccessDeniedException.builder().message("denied").statusCode(500).build();
    GlueException throttled =
        (GlueException) ThrottlingException.builder().message("slow down").statusCode(500).build();
    GlueException misscoped =
        (GlueException)
            GlueException.builder()
                .message("Credential should be scoped to a valid region")
                .statusCode(500)
                .build();
    GlueException rejected =
        (GlueException)
            GlueException.builder()
                .message("denied")
                .statusCode(500)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("InvalidAccessKeyId").build())
                .build();
    GlueException missing =
        (GlueException) EntityNotFoundException.builder().message("gone").statusCode(500).build();
    GlueException exists =
        (GlueException) AlreadyExistsException.builder().message("there").statusCode(500).build();

    RuntimeException throttling =
        GlueExceptionConverter.toClientException(throttled, "table t", null);
    assertInstanceOf(ServiceUnavailableException.class, throttling);
    assertTrue(throttling.getMessage().contains("throttled"), throttling.getMessage());
    assertInstanceOf(
        IllegalArgumentException.class,
        GlueExceptionConverter.toClientException(misscoped, "table t", null));
    assertInstanceOf(
        ForbiddenException.class,
        GlueExceptionConverter.toClientException(rejected, "table t", null));
    assertInstanceOf(
        OptimisticLockException.class,
        GlueExceptionConverter.toClientException(concurrent, "table t", null));
    assertInstanceOf(
        IllegalArgumentException.class,
        GlueExceptionConverter.toClientException(invalid, "table t", null));
    assertInstanceOf(
        IllegalArgumentException.class,
        GlueExceptionConverter.toClientException(validation, "table t", null));
    assertInstanceOf(
        ForbiddenException.class,
        GlueExceptionConverter.toClientException(denied, "table t", null));
    // Left to the caller whatever the status, as before.
    assertNull(GlueExceptionConverter.toClientException(missing, "table t", null));
    assertNull(GlueExceptionConverter.toClientException(exists, "table t", null));
    assertInstanceOf(
        NoSuchTableException.class, GlueExceptionConverter.toTableException(missing, "table t"));
    assertInstanceOf(
        TableAlreadyExistsException.class,
        GlueExceptionConverter.toTableException(exists, "table t"));
  }

  @Test
  public void testIcebergGravitinoExceptionsPassThrough() {
    NoSuchTableException original = new NoSuchTableException("gone");
    assertSame(original, GlueExceptionConverter.toIcebergException(original, "table t"));
    UnsupportedOperationException unsupported =
        new UnsupportedOperationException("Transform is not supported: bucket");
    assertSame(unsupported, GlueExceptionConverter.toIcebergException(unsupported, "table t"));
  }

  @Test
  public void testServiceScopeErrorIsNotRegionMismatch() {
    GlueException serviceError =
        (GlueException)
            GlueException.builder()
                .message("Credential should be scoped to correct service: 'glue'.")
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("InvalidSignatureException")
                        .errorMessage("Credential should be scoped to correct service: 'glue'.")
                        .build())
                .build();

    assertFalse(GlueExceptionConverter.isRegionScopeFailure(serviceError));
  }

  @Test
  public void testRegionScopeErrorIsNotReportedAsRejectedCredentials() {
    GlueException regionError =
        (GlueException)
            GlueException.builder()
                .message("Credential should be scoped to a valid region.")
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("InvalidSignatureException")
                        .errorMessage("Credential should be scoped to a valid region.")
                        .build())
                .build();

    assertFalse(GlueExceptionConverter.isAuthenticationFailure(regionError));
    String message = GlueExceptionConverter.toConnectionException(regionError).getMessage();
    assertTrue(message.contains(GlueConstants.AWS_REGION), message);
    assertFalse(message.contains("rejected the configured credentials"), message);
  }

  @Test
  void testIcebergS3FailuresMapByStatus() {
    assertInstanceOf(
        NotFoundException.class,
        GlueExceptionConverter.toIcebergException(s3Exception(404, "NoSuchBucket"), "table t"));
    assertInstanceOf(
        ServiceUnavailableException.class,
        GlueExceptionConverter.toIcebergException(s3Exception(503, "SlowDown"), "table t"));
    assertInstanceOf(
        IllegalArgumentException.class,
        GlueExceptionConverter.toIcebergException(
            s3Exception(301, "PermanentRedirect"), "table t"));
    RuntimeException other =
        GlueExceptionConverter.toIcebergException(s3Exception(500, "InternalError"), "table t");
    assertTrue(other.getMessage().startsWith("S3 error"), other.getMessage());
    assertTrue(other.getMessage().contains("[InternalError]"), other.getMessage());
  }

  @Test
  void testIcebergS3RedirectPointsAtBucketRegion() {
    RuntimeException converted =
        GlueExceptionConverter.toIcebergException(s3Exception(301, "PermanentRedirect"), "table t");
    assertInstanceOf(IllegalArgumentException.class, converted);
    assertTrue(converted.getMessage().contains("different region"), converted.getMessage());
    assertTrue(converted.getMessage().contains("table t"), converted.getMessage());
  }

  @Test
  void testIcebergClientFailureDoesNotBlameGlue() {
    RuntimeException converted =
        GlueExceptionConverter.toIcebergException(
            new RuntimeException(
                "wrapped",
                SdkClientException.create("Unable to execute HTTP request: Read timed out")),
            "Iceberg metadata of table t");
    assertInstanceOf(ConnectionFailedException.class, converted);
    assertTrue(converted.getMessage().contains("AWS (Glue or S3)"), converted.getMessage());
  }

  private static RuntimeException s3Exception(int status, String code) {
    return new RuntimeException(
        "wrapped",
        S3Exception.builder()
            .statusCode(status)
            .awsErrorDetails(
                AwsErrorDetails.builder().errorCode(code).errorMessage("message").build())
            .build());
  }
}

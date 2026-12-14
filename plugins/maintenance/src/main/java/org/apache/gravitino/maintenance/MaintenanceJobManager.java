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
package org.apache.gravitino.maintenance;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.job.JobHandle;
import org.apache.gravitino.job.JobOperationDispatcher;
import org.apache.gravitino.maintenance.model.OccupancyClaim;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpecFactory;
import org.apache.gravitino.maintenance.scheduler.job.MaintenanceJobConfBuilder;
import org.apache.gravitino.maintenance.scheduler.job.MaintenanceJobTemplates;
import org.apache.gravitino.maintenance.storage.service.TableMaintenanceActionMetaService;
import org.apache.gravitino.meta.JobEntity;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Submits TMS Spark jobs and binds the resulting job run id onto soft-slot claims.
 *
 * <p>{@link #submitAndBind} does {@code jobConf =
 * MaintenanceJobConfBuilder.applyActionIdsFromClaims(jobConf, claims)}, then {@code runJob} and
 * bind {@code job_id}. When authorization is enabled, {@code runJob} runs as the configured {@link
 * TableMaintenanceConfig#JOB_SUBMITTER} USER so {@link org.apache.gravitino.job.JobManager} sets a
 * stable job owner (including for GROUP-owned metalakes). The same principal is checked against the
 * REST {@code runJob} authorization expression before submit. If {@code runJob} succeeds but bind
 * fails, the orphaned Spark job is cancelled and unbound claims are released. Callers that fail
 * before {@code runJob} must release claims themselves.
 */
public class MaintenanceJobManager {

  private static final Logger LOG = LoggerFactory.getLogger(MaintenanceJobManager.class);

  /**
   * Same expression as {@code JobOperations.runJob}. TMS submits in-process and must enforce it
   * here because the REST authorization interceptor does not run on the dispatcher path.
   */
  static final String RUN_JOB_AUTHORIZATION_EXPRESSION =
      "METALAKE::OWNER || (METALAKE::RUN_JOB && (ANY_USE_JOB_TEMPLATE || JOB_TEMPLATE::OWNER))";

  private static final TableMaintenanceActionMetaService ACTION_SERVICE =
      TableMaintenanceActionMetaService.getInstance();

  private static volatile MaintenanceJobManager instance;

  private final JobOperationDispatcher jobOperationDispatcher;
  private final boolean authorizationEnabled;
  @Nullable private final String jobSubmitter;
  /** Test override; production uses {@link GravitinoAuthorizerProvider}. */
  @Nullable private final GravitinoAuthorizer authorizerOverride;

  /**
   * Returns the shared TMS job manager for the server process.
   *
   * <p>Composition roots (for example the table-maintenance REST feature) resolve dispatchers from
   * {@link org.apache.gravitino.GravitinoEnv} and pass them in.
   *
   * @param jobOperationDispatcher job submit/cancel dispatcher
   * @param authorizationEnabled whether {@code gravitino.authorization.enable} is true
   * @param jobSubmitter configured submitter USER when authorization is enabled, else {@code null}
   * @return singleton manager
   */
  public static MaintenanceJobManager getInstance(
      JobOperationDispatcher jobOperationDispatcher,
      boolean authorizationEnabled,
      @Nullable String jobSubmitter) {
    if (instance == null) {
      synchronized (MaintenanceJobManager.class) {
        if (instance == null) {
          instance =
              new MaintenanceJobManager(jobOperationDispatcher, authorizationEnabled, jobSubmitter);
        }
      }
    }
    return instance;
  }

  /**
   * Test / override constructor. Production code should use {@link #getInstance}.
   *
   * @param jobOperationDispatcher job submit/cancel dispatcher
   * @param authorizationEnabled whether authorization is enabled
   * @param jobSubmitter configured submitter USER when authorization is enabled, else {@code null}
   */
  MaintenanceJobManager(
      JobOperationDispatcher jobOperationDispatcher,
      boolean authorizationEnabled,
      @Nullable String jobSubmitter) {
    this(jobOperationDispatcher, authorizationEnabled, jobSubmitter, null);
  }

  /**
   * Test constructor that injects a {@link GravitinoAuthorizer} instead of reading {@link
   * GravitinoAuthorizerProvider}.
   *
   * @param jobOperationDispatcher job submit/cancel dispatcher
   * @param authorizationEnabled whether authorization is enabled
   * @param jobSubmitter configured submitter USER when authorization is enabled, else {@code null}
   * @param authorizerOverride authorizer used when authorization is enabled; {@code null} uses the
   *     provider
   */
  MaintenanceJobManager(
      JobOperationDispatcher jobOperationDispatcher,
      boolean authorizationEnabled,
      @Nullable String jobSubmitter,
      @Nullable GravitinoAuthorizer authorizerOverride) {
    this.jobOperationDispatcher = Preconditions.checkNotNull(jobOperationDispatcher);
    this.authorizationEnabled = authorizationEnabled;
    this.authorizerOverride = authorizerOverride;
    if (authorizationEnabled) {
      Preconditions.checkArgument(
          jobSubmitter != null && !jobSubmitter.trim().isEmpty(),
          "jobSubmitter is required when authorization is enabled");
      this.jobSubmitter = jobSubmitter.trim();
    } else {
      this.jobSubmitter = null;
    }
  }

  /**
   * Applies claim {@code action_id}s onto {@code tasks[]}, runs the TMS maintenance template, and
   * binds {@code job_id} on the claims.
   *
   * @param metalake metalake name
   * @param jobConf runtime jobConf from {@link MaintenanceJobSpecFactory#jobConfForSpec} (secrets
   *     already resolved); {@code tasks[]} must not yet carry {@code action_id}
   * @param claims soft-slot claims from acquire (non-empty, parallel to {@code tasks[]})
   * @return job run id when run+bind succeeded; empty when submit or bind failed (claims released)
   */
  public Optional<Long> submitAndBind(
      String metalake, Map<String, String> jobConf, List<OccupancyClaim> claims) {
    Preconditions.checkNotNull(metalake, "metalake");
    Preconditions.checkNotNull(jobConf, "jobConf");
    Preconditions.checkArgument(claims != null && !claims.isEmpty(), "claims must be non-empty");

    Long jobId = null;
    try {
      jobConf = MaintenanceJobConfBuilder.applyActionIdsFromClaims(jobConf, claims);
      JobEntity job = runIcebergMaintenanceJob(metalake, jobConf);
      jobId = job.id();
      ACTION_SERVICE.bindJobIds(claims, jobId);
      return Optional.of(jobId);
    } catch (RuntimeException e) {
      if (jobId != null) {
        try {
          jobOperationDispatcher.cancelJob(metalake, JobHandle.JOB_ID_PREFIX + jobId);
        } catch (RuntimeException cancelError) {
          LOG.warn(
              "Failed to cancel orphaned TMS Spark job {} under metalake {} after bind failure",
              jobId,
              metalake,
              cancelError);
        }
      }
      try {
        ACTION_SERVICE.deleteClaims(claims);
      } catch (RuntimeException releaseError) {
        LOG.warn("Failed to release occupancy claims after submit failure", releaseError);
      }
      LOG.warn(
          "Failed TMS job submitAndBind for action_ids {}: {}",
          claims.stream().map(c -> Long.toString(c.actionId())).collect(Collectors.joining(",")),
          e.toString());
      return Optional.empty();
    }
  }

  /**
   * Runs the Iceberg maintenance template.
   *
   * <p>When authorization is disabled, calls {@code runJob} on the current thread. When
   * authorization is enabled, runs under {@code doAs(jobSubmitter)}: first evaluates the same
   * {@code runJob} authorization expression as the REST API, then submits so {@link
   * org.apache.gravitino.job.JobManager} records that USER as the job owner.
   */
  JobEntity runIcebergMaintenanceJob(String metalake, Map<String, String> jobConf) {
    if (!authorizationEnabled) {
      return runJob(metalake, jobConf);
    }
    try {
      return PrincipalUtils.doAs(
          new UserPrincipal(jobSubmitter),
          () -> {
            requireRunJobPrivilege(metalake);
            return runJob(metalake, jobConf);
          });
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException("Failed to submit TMS job as submitter " + jobSubmitter, e);
    }
  }

  /**
   * Enforces the REST {@code runJob} privilege expression for the current principal.
   *
   * @param metalake metalake name
   * @throws ForbiddenException when the submitter lacks {@code RUN_JOB} / {@code USE_JOB_TEMPLATE}
   *     (or ownership alternatives in the expression)
   */
  void requireRunJobPrivilege(String metalake) {
    String template = MaintenanceJobTemplates.ICEBERG_MAINTENANCE_TEMPLATE;
    Map<Entity.EntityType, NameIdentifier> metadataContext =
        ImmutableMap.of(
            Entity.EntityType.METALAKE,
            NameIdentifierUtil.ofMetalake(metalake),
            Entity.EntityType.JOB_TEMPLATE,
            NameIdentifierUtil.ofJobTemplate(metalake, template));
    AuthorizationExpressionEvaluator evaluator =
        new AuthorizationExpressionEvaluator(RUN_JOB_AUTHORIZATION_EXPRESSION, authorizer());
    if (!evaluator.evaluate(metadataContext, new AuthorizationRequestContext())) {
      throw new ForbiddenException(
          "User '%s' is not authorized to perform operation 'runJob' on metadata '%s'",
          jobSubmitter, metalake);
    }
  }

  private GravitinoAuthorizer authorizer() {
    if (authorizerOverride != null) {
      return authorizerOverride;
    }
    GravitinoAuthorizer authorizer =
        GravitinoAuthorizerProvider.getInstance().getGravitinoAuthorizer();
    Preconditions.checkState(
        authorizer != null,
        "GravitinoAuthorizer is not initialized while authorization is enabled");
    return authorizer;
  }

  private JobEntity runJob(String metalake, Map<String, String> jobConf) {
    return jobOperationDispatcher.runJob(
        metalake, MaintenanceJobTemplates.ICEBERG_MAINTENANCE_TEMPLATE, jobConf);
  }
}

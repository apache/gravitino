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
package org.apache.gravitino.maintenance.optimizer.recommender.handler;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionPath;
import org.apache.gravitino.maintenance.optimizer.api.common.Strategy;
import org.apache.gravitino.maintenance.optimizer.api.recommender.JobExecutionContext;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyHandlerContext;
import org.apache.gravitino.maintenance.optimizer.recommender.handler.manifest.ManifestRewriteExpressionContext;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.rel.Table;

/**
 * Strategy handler for Iceberg rewrite-manifests.
 *
 * <p>Manifest-specific preparation (spec resolution, snapshot check, by-spec flattening) lives in
 * {@link ManifestRewriteExpressionContext}. Trigger and score evaluation reuse {@link
 * BaseExpressionStrategyHandler}, matching compaction / snapshot / orphan handlers.
 */
public final class ManifestRewriteStrategyHandler extends BaseExpressionStrategyHandler {

  private int resolvedSpec;
  @Nullable private Boolean useCaching;

  @Override
  public Set<DataRequirement> dataRequirements() {
    // Table-level only: keep isPartitionTable() false so evaluation uses flattened table stats.
    return Set.of(DataRequirement.TABLE_METADATA, DataRequirement.TABLE_STATISTICS);
  }

  @Override
  public String strategyType() {
    return IcebergRewriteManifestsContent.STRATEGY_TYPE_VALUE;
  }

  @Override
  protected Optional<StrategyHandlerContext> prepareContext(StrategyHandlerContext context) {
    Optional<ManifestRewriteExpressionContext.Prepared> prepared =
        ManifestRewriteExpressionContext.prepare(context);
    if (prepared.isEmpty()) {
      return Optional.empty();
    }
    resolvedSpec = prepared.get().resolvedSpec();
    useCaching = prepared.get().useCaching();
    return Optional.of(prepared.get().handlerContext());
  }

  @Override
  protected JobExecutionContext buildJobExecutionContext(
      NameIdentifier nameIdentifier,
      Strategy strategy,
      Table tableMetadata,
      List<PartitionPath> partitions,
      Map<String, String> jobOptions) {
    return new ManifestRewriteJobContext(nameIdentifier, resolvedSpec, useCaching);
  }
}

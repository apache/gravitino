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

import com.google.common.base.Preconditions;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionPath;
import org.apache.gravitino.maintenance.optimizer.api.common.Strategy;
import org.apache.gravitino.maintenance.optimizer.api.recommender.JobExecutionContext;
import org.apache.gravitino.maintenance.optimizer.recommender.statistics.ManifestRewriteTableStatistics;
import org.apache.gravitino.policy.IcebergRewriteManifestsContent;
import org.apache.gravitino.rel.Table;

/**
 * Strategy handler that builds rewrite-manifests job contexts from table metadata and strategy
 * settings.
 *
 * <p>By-spec collector output is projected to flat expression metrics by {@link
 * ManifestRewriteTableStatistics} before this handler runs (same shape as compaction stats).
 */
public class ManifestRewriteStrategyHandler extends BaseExpressionStrategyHandler {

  /** Registered strategy type. */
  public static final String NAME = IcebergRewriteManifestsContent.STRATEGY_TYPE_VALUE;

  @Override
  public Set<DataRequirement> dataRequirements() {
    return EnumSet.of(DataRequirement.TABLE_METADATA, DataRequirement.TABLE_STATISTICS);
  }

  @Override
  public String strategyType() {
    return NAME;
  }

  @Override
  protected JobExecutionContext buildJobExecutionContext(
      NameIdentifier nameIdentifier,
      Strategy strategy,
      Table tableMetadata,
      List<PartitionPath> partitions,
      Map<String, String> jobOptions) {
    Integer specId =
        ManifestRewriteTableStatistics.resolveSpecId(strategy.rules(), tableMetadata.properties());
    Preconditions.checkArgument(
        specId != null, "spec_id must be set on the policy or resolvable from default-spec-id");
    return new ManifestRewriteJobContext(
        nameIdentifier, specId, ManifestRewriteTableStatistics.useCaching(strategy.rules()));
  }
}

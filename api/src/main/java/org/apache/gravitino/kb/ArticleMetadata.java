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

package org.apache.gravitino.kb;

import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.Audit;
import org.apache.gravitino.Auditable;
import org.apache.gravitino.annotation.Evolving;
import org.apache.gravitino.authorization.Owner;

/** Article metadata and visible relation previews for one effective revision. */
@Evolving
public interface ArticleMetadata extends Auditable {
  /**
   * @return the immutable article name, unique within the metalake
   */
  String name();

  /**
   * @return the display title, which may be shared by multiple articles
   */
  String title();

  /**
   * @return the direct owner, or null when no owner relation exists
   */
  @Nullable
  Owner owner();

  /**
   * @return the article status
   */
  ArticleStatus status();

  /**
   * @return the visible Domain names; may be empty
   */
  String[] domains();

  /**
   * @return the short comment, or {@code null} if not set
   */
  @Nullable
  String comment();

  /**
   * @return alternative words for the same topic; never {@code null}
   */
  String[] synonyms();

  /**
   * @return free text describing where the article came from, or {@code null} if not set
   */
  @Nullable
  String sourceReference();

  /**
   * @return custom properties of the article
   */
  Map<String, String> properties();

  /**
   * @return the visible asset bindings in the requested preview window
   */
  ArticleObjectIdentifier[] objects();

  /**
   * @return whether more visible assets follow the preview
   */
  boolean objectsHasMore();

  /**
   * @return the audit information
   */
  @Override
  Audit auditInfo();

  /**
   * @return the readable Terms in the requested binding window
   */
  ArticleTermBinding[] terms();

  /**
   * @return whether more readable Terms follow this preview
   */
  boolean termsHasMore();
}

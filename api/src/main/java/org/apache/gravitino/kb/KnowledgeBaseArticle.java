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

import com.google.common.base.Preconditions;
import org.apache.gravitino.annotation.Evolving;

/** A metalake-scoped article with metadata, Domain membership and visible bindings. */
@Evolving
public interface KnowledgeBaseArticle extends ArticleMetadata {

  /**
   * Validates an explicit article name and returns its NFC spelling for storage and lookup.
   *
   * @param name the article name
   * @return the normalized article name
   */
  static String normalizeName(String name) {
    return ArticleValidation.name(Preconditions.checkNotNull(name, "name"));
  }

  /** Maximum length of the immutable article name. */
  int NAME_MAX_LENGTH = 128;

  /** Maximum length of the title. */
  int TITLE_MAX_LENGTH = 512;

  /** Maximum length of the short comment. */
  int COMMENT_MAX_LENGTH = 256;

  /** Maximum length of one synonym. */
  int SYNONYM_MAX_LENGTH = 128;

  /** Maximum number of synonyms of one article. */
  int SYNONYMS_MAX_COUNT = 20;

  /** Maximum length of the source reference. */
  int SOURCE_REFERENCE_MAX_LENGTH = 1024;

  /**
   * The default maximum body size in UTF-8 bytes (1 MiB). The size is enforced by the server at
   * write time; this API does not check the body size.
   */
  long DEFAULT_MAX_BODY_BYTES = 1L << 20;

  /**
   * The configurable maximum body size, the MySQL {@code MEDIUMTEXT} capacity. The size is enforced
   * by the server at write time; this API does not check the body size.
   */
  long MAX_BODY_BYTES_LIMIT = 16_777_215L;

  /**
   * @return the opaque editing token for this metalake, article identity and revision
   */
  String revisionToken();
}

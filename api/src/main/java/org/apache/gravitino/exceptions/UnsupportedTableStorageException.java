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

package org.apache.gravitino.exceptions;

/**
 * Thrown when the server cannot perform a dataset I/O operation for a table's storage location.
 *
 * <p>For example, server-side Lance dataset creation, opening, registration validation, alteration,
 * or deletion throws this exception when the resolved table location uses an unsupported storage
 * scheme such as {@code hdfs} or {@code viewfs}.
 *
 * <p>Only when thrown by a table load after locating a stored table row does this exception imply
 * that the table metadata exists even though the dataset cannot be opened. Creation and
 * registration paths throw this exception before any table row is persisted, so callers must not
 * infer table existence from this exception outside a load path.
 */
public class UnsupportedTableStorageException extends UnsupportedOperationException {

  /**
   * Constructs the exception with the caller-facing reason.
   *
   * @param message the reason the dataset location cannot be used
   */
  public UnsupportedTableStorageException(String message) {
    super(message);
  }
}

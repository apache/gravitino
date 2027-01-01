# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from gravitino.constants.error import ErrorConstants
from gravitino.exceptions.base import (
    ForbiddenException,
    IllegalArgumentException,
    LookupTooBroadException,
    MetalakeNotInUseException,
    NoSuchDomainException,
    NoSuchMetalakeException,
    NoSuchMetadataObjectException,
    NoSuchTermException,
    TermAlreadyExistsException,
    TermVersionConflictException,
    UnapprovedTermException,
)
from gravitino.exceptions.handlers.rest_error_handler import CodeMappingErrorHandler


class GlossaryErrorHandler(CodeMappingErrorHandler):
    """Map glossary errors by response code and exception type."""

    _code_exception_map = {
        ErrorConstants.ILLEGAL_ARGUMENTS_CODE: {
            LookupTooBroadException.__name__: LookupTooBroadException,
            IllegalArgumentException.__name__: IllegalArgumentException,
        },
        ErrorConstants.NOT_FOUND_CODE: {
            cls.__name__: cls
            for cls in (
                NoSuchTermException,
                NoSuchDomainException,
                NoSuchMetalakeException,
                NoSuchMetadataObjectException,
            )
        },
        ErrorConstants.ALREADY_EXISTS_CODE: {
            TermAlreadyExistsException.__name__: TermAlreadyExistsException,
        },
        ErrorConstants.OPTIMISTIC_LOCK_CONFLICT_CODE: {
            TermVersionConflictException.__name__: TermVersionConflictException,
        },
        ErrorConstants.UNSUPPORTED_OPERATION_CODE: {
            UnapprovedTermException.__name__: UnapprovedTermException,
        },
        ErrorConstants.FORBIDDEN_CODE: ForbiddenException,
        ErrorConstants.NOT_IN_USE_CODE: {
            MetalakeNotInUseException.__name__: MetalakeNotInUseException,
        },
        ErrorConstants.INTERNAL_ERROR_CODE: RuntimeError,
    }


GLOSSARY_ERROR_HANDLER = GlossaryErrorHandler()

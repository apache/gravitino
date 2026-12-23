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

import unittest
from io import BytesIO
from unittest.mock import patch
from urllib.error import HTTPError

from gravitino.dto.responses.error_response import ErrorResponse
from gravitino.exceptions.base import (
    AlreadyExistsException,
    CatalogAlreadyExistsException,
    CatalogNotInUseException,
    ConnectionFailedException,
    ForbiddenException,
    IllegalArgumentException,
    IllegalMetadataObjectException,
    IllegalSemanticModelException,
    IllegalPrivilegeException,
    IllegalRoleException,
    IllegalStatisticNameException,
    InUseException,
    InternalError,
    MetalakeAlreadyExistsException,
    MetalakeNotInUseException,
    NonEmptySchemaException,
    NoSuchCatalogException,
    NoSuchCredentialException,
    NoSuchFilesetException,
    NoSuchMetalakeException,
    NoSuchMetadataObjectException,
    NoSuchPartitionException,
    NoSuchRoleException,
    NoSuchGroupException,
    NoSuchSchemaException,
    NoSuchSemanticModelException,
    NoSuchTableException,
    NoSuchUserException,
    NoSuchViewException,
    NotEmptyException,
    NotFoundException,
    NotInUseException,
    OptimisticLockException,
    PartitionAlreadyExistsException,
    RESTException,
    RoleAlreadyExistsException,
    SchemaAlreadyExistsException,
    SemanticModelAlreadyExistsException,
    ServiceUnavailableException,
    TableAlreadyExistsException,
    UnauthorizedException,
    UnsupportedOperationException,
    UserAlreadyExistsException,
    ViewAlreadyExistsException,
    GroupAlreadyExistsException,
)
from gravitino.exceptions.handlers.catalog_error_handler import CATALOG_ERROR_HANDLER
from gravitino.exceptions.handlers.credential_error_handler import (
    CREDENTIAL_ERROR_HANDLER,
)
from gravitino.exceptions.handlers.fileset_error_handler import FILESET_ERROR_HANDLER
from gravitino.exceptions.handlers.group_error_handler import GROUP_ERROR_HANDLER
from gravitino.exceptions.handlers.metalake_error_handler import METALAKE_ERROR_HANDLER
from gravitino.exceptions.handlers.partition_error_handler import (
    PARTITION_ERROR_HANDLER,
)
from gravitino.exceptions.handlers.rest_error_handler import REST_ERROR_HANDLER
from gravitino.exceptions.handlers.statistics_error_handler import (
    STATISTICS_ERROR_HANDLER,
)
from gravitino.exceptions.handlers.semantic_model_error_handler import (
    SEMANTIC_MODEL_ERROR_HANDLER,
)
from gravitino.exceptions.handlers.permission_error_handler import (
    PERMISSION_ERROR_HANDLER,
)
from gravitino.exceptions.handlers.policy_error_handler import POLICY_ERROR_HANDLER
from gravitino.exceptions.handlers.role_error_handler import ROLE_ERROR_HANDLER
from gravitino.exceptions.handlers.schema_error_handler import SCHEMA_ERROR_HANDLER
from gravitino.exceptions.handlers.table_error_handler import TABLE_ERROR_HANDLER
from gravitino.exceptions.handlers.user_error_handler import USER_ERROR_HANDLER
from gravitino.exceptions.handlers.view_error_handler import VIEW_ERROR_HANDLER
from gravitino.utils.http_client import HTTPClient


class TestErrorHandler(unittest.TestCase):
    def test_http_unauthorized_response(self):
        body = (
            b'{"code":1011,"type":"UnauthorizedException",'
            b'"message":"Authentication failed","stack":null}'
        )
        with patch("gravitino.utils.http_client.build_opener") as build_opener:
            build_opener.return_value.open.side_effect = HTTPError(
                "http://localhost:8090/api/test",
                401,
                "Unauthorized",
                None,
                BytesIO(body),
            )
            with self.assertRaisesRegex(UnauthorizedException, "Authentication failed"):
                HTTPClient("http://localhost:8090").get(
                    "/api/test", error_handler=TABLE_ERROR_HANDLER
                )

    def test_unauthorized_error_code_across_handlers(self):
        response = ErrorResponse.from_json(
            '{"code":1011,"type":"UnauthorizedException",'
            '"message":"Authentication failed","stack":null}'
        )
        generated = ErrorResponse.generate_error_response(
            UnauthorizedException, "Authentication failed"
        )
        self.assertEqual(1011, generated.code())

        for handler in (
            REST_ERROR_HANDLER,
            TABLE_ERROR_HANDLER,
            VIEW_ERROR_HANDLER,
            PARTITION_ERROR_HANDLER,
            STATISTICS_ERROR_HANDLER,
            CATALOG_ERROR_HANDLER,
        ):
            with self.subTest(handler=type(handler).__name__):
                with self.assertRaisesRegex(
                    UnauthorizedException, "Authentication failed"
                ):
                    handler.handle(response)

    def test_unrecognized_error_code_across_specialized_handlers(self):
        response = ErrorResponse.from_json(
            '{"code":1999,"type":"FutureServerException",'
            '"message":"Future server error","stack":null}'
        )
        for handler in (
            TABLE_ERROR_HANDLER,
            VIEW_ERROR_HANDLER,
            PARTITION_ERROR_HANDLER,
            STATISTICS_ERROR_HANDLER,
        ):
            with self.subTest(handler=type(handler).__name__):
                with self.assertRaisesRegex(RESTException, "Future server error"):
                    handler.handle(response)

    def test_statistics_handler_keeps_specific_errors(self):
        response = ErrorResponse.from_json(
            '{"code":1001,"type":"IllegalArgumentException",'
            '"message":"Invalid statistic","stack":null}'
        )
        with self.assertRaisesRegex(IllegalArgumentException, "Invalid statistic"):
            STATISTICS_ERROR_HANDLER.handle(response)

        specific_response = ErrorResponse.from_json(
            '{"code":1001,"type":"IllegalStatisticNameException",'
            '"message":"Invalid statistic name","stack":null}'
        )
        with self.assertRaisesRegex(
            IllegalStatisticNameException, "Invalid statistic name"
        ):
            STATISTICS_ERROR_HANDLER.handle(specific_response)

    def test_statistics_handler_forwards_unrecognized_codes(self):
        for code, exception in ((1011, UnauthorizedException), (1999, RESTException)):
            with self.subTest(code=code):
                response = ErrorResponse.from_json(
                    f'{{"code":{code},"type":"UnexpectedError",'
                    '"message":"Server error","stack":null}'
                )
                with self.assertRaisesRegex(exception, "Server error"):
                    STATISTICS_ERROR_HANDLER.handle(response)

    def test_optimistic_lock_conflict(self):
        response = ErrorResponse.from_json(
            '{"code":1012,"type":"OptimisticLockException",'
            '"message":"Concurrent update","stack":null}'
        )
        generated = ErrorResponse.generate_error_response(
            OptimisticLockException, "Concurrent update"
        )
        self.assertEqual(1012, generated.code())

        for handler in (
            REST_ERROR_HANDLER,
            TABLE_ERROR_HANDLER,
            VIEW_ERROR_HANDLER,
            PARTITION_ERROR_HANDLER,
            STATISTICS_ERROR_HANDLER,
            CATALOG_ERROR_HANDLER,
        ):
            with self.subTest(handler=type(handler).__name__):
                with self.assertRaisesRegex(
                    OptimisticLockException, "Concurrent update"
                ):
                    handler.handle(response)

    def test_service_unavailable(self):
        response = ErrorResponse.from_json(
            '{"code":1013,"type":"ServiceUnavailableException",'
            '"message":"Service unavailable","stack":null}'
        )
        generated = ErrorResponse.generate_error_response(
            ServiceUnavailableException, "Service unavailable"
        )
        self.assertEqual(1013, generated.code())

        for handler in (
            REST_ERROR_HANDLER,
            TABLE_ERROR_HANDLER,
            VIEW_ERROR_HANDLER,
            PARTITION_ERROR_HANDLER,
            STATISTICS_ERROR_HANDLER,
            CATALOG_ERROR_HANDLER,
        ):
            with self.subTest(handler=type(handler).__name__):
                with self.assertRaisesRegex(
                    ServiceUnavailableException, "Service unavailable"
                ):
                    handler.handle(response)

    def test_rest_error_handler(self):
        with self.assertRaises(RESTException):
            REST_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(RESTException, "mock error")
            )

        with self.assertRaises(IllegalArgumentException):
            REST_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalArgumentException, "mock error"
                )
            )

        with self.assertRaises(InternalError):
            REST_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InternalError, "mock error")
            )

        with self.assertRaises(NotFoundException):
            REST_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotFoundException, "mock error")
            )

        with self.assertRaises(NotFoundException):
            REST_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchFilesetException, "mock error"
                )
            )

        with self.assertRaises(AlreadyExistsException):
            REST_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    AlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(NotEmptyException):
            REST_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotEmptyException, "mock error")
            )

        with self.assertRaises(UnsupportedOperationException):
            REST_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    UnsupportedOperationException, "mock error"
                )
            )

        with self.assertRaises(RESTException):
            REST_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_fileset_error_handler(self):

        with self.assertRaises(InUseException):
            FILESET_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InUseException, "mock error")
            )
        with self.assertRaises(NoSuchFilesetException):
            FILESET_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchFilesetException, "mock error"
                )
            )

        with self.assertRaises(NoSuchSchemaException):
            FILESET_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchSchemaException, "mock error"
                )
            )

        with self.assertRaises(InternalError):
            FILESET_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InternalError, "mock error")
            )

        with self.assertRaises(RESTException):
            FILESET_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_credential_error_handler(self):
        with self.assertRaises(NoSuchCredentialException):
            CREDENTIAL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchCredentialException, "mock error"
                )
            )

        with self.assertRaises(InternalError):
            CREDENTIAL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InternalError, "mock error")
            )

        with self.assertRaises(RESTException):
            CREDENTIAL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_metalake_error_handler(self):
        with self.assertRaises(NoSuchMetalakeException):
            METALAKE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchMetalakeException, "mock error"
                )
            )

        with self.assertRaises(MetalakeAlreadyExistsException):
            METALAKE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    MetalakeAlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(InternalError):
            METALAKE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InternalError, "mock error")
            )

        with self.assertRaises(RESTException):
            METALAKE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_catalog_error_handler(self):

        with self.assertRaises(InUseException):
            CATALOG_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InUseException, "mock error")
            )
        with self.assertRaises(ConnectionFailedException):
            CATALOG_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    ConnectionFailedException, "mock error"
                )
            )

        with self.assertRaises(NoSuchMetalakeException):
            CATALOG_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchMetalakeException, "mock error"
                )
            )

        with self.assertRaises(NoSuchCatalogException):
            CATALOG_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchCatalogException, "mock error"
                )
            )

        with self.assertRaises(CatalogAlreadyExistsException):
            CATALOG_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    CatalogAlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(ForbiddenException):
            CATALOG_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(ForbiddenException, "mock error")
            )

        with self.assertRaises(InternalError):
            CATALOG_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InternalError, "mock error")
            )

        with self.assertRaises(RESTException):
            CATALOG_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_schema_error_handler(self):

        with self.assertRaises(InUseException):
            SCHEMA_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InUseException, "mock error")
            )
        with self.assertRaises(NoSuchCatalogException):
            SCHEMA_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchCatalogException, "mock error"
                )
            )

        with self.assertRaises(NoSuchSchemaException):
            SCHEMA_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchSchemaException, "mock error"
                )
            )

        with self.assertRaises(SchemaAlreadyExistsException):
            SCHEMA_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    SchemaAlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(NonEmptySchemaException):
            SCHEMA_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NonEmptySchemaException, "mock error"
                )
            )

        with self.assertRaises(UnsupportedOperationException):
            SCHEMA_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    UnsupportedOperationException, "mock error"
                )
            )

        with self.assertRaises(InternalError):
            SCHEMA_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InternalError, "mock error")
            )

        with self.assertRaises(RESTException):
            SCHEMA_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_partition_error_handler(self):
        with self.assertRaises(IllegalArgumentException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalArgumentException, "mock error"
                )
            )

        with self.assertRaises(NoSuchSchemaException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchSchemaException, "mock error"
                )
            )

        with self.assertRaises(NoSuchTableException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchTableException, "mock error"
                )
            )

        with self.assertRaises(NoSuchPartitionException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchPartitionException, "mock error"
                )
            )

        with self.assertRaises(NotFoundException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotFoundException, "mock error")
            )

        with self.assertRaises(PartitionAlreadyExistsException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    PartitionAlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(RuntimeError):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(RuntimeError, "mock error")
            )

        with self.assertRaises(UnsupportedOperationException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    UnsupportedOperationException, "mock error"
                )
            )

        with self.assertRaises(CatalogNotInUseException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    CatalogNotInUseException, "mock error"
                )
            )

        with self.assertRaises(MetalakeNotInUseException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    MetalakeNotInUseException, "mock error"
                )
            )

        with self.assertRaises(NotInUseException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotInUseException, "mock error")
            )

        with self.assertRaises(RESTException):
            PARTITION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_table_error_handler(self):
        with self.assertRaises(IllegalArgumentException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalArgumentException, "mock error"
                )
            )

        with self.assertRaises(NoSuchSchemaException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchSchemaException, "mock error"
                )
            )

        with self.assertRaises(NoSuchTableException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchTableException, "mock error"
                )
            )

        with self.assertRaises(NotFoundException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotFoundException, "mock error")
            )

        with self.assertRaises(TableAlreadyExistsException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    TableAlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(RuntimeError):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(RuntimeError, "mock error")
            )

        with self.assertRaises(UnsupportedOperationException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    UnsupportedOperationException, "mock error"
                )
            )

        with self.assertRaises(ForbiddenException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(ForbiddenException, "mock error")
            )

        with self.assertRaises(CatalogNotInUseException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    CatalogNotInUseException, "mock error"
                )
            )

        with self.assertRaises(MetalakeNotInUseException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    MetalakeNotInUseException, "mock error"
                )
            )

        with self.assertRaises(NotInUseException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotInUseException, "mock error")
            )

        with self.assertRaises(RESTException):
            TABLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_view_error_handler(self):
        with self.assertRaises(IllegalArgumentException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalArgumentException, "mock error"
                )
            )

        with self.assertRaises(NoSuchCatalogException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchCatalogException, "mock error"
                )
            )

        with self.assertRaises(NoSuchSchemaException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchSchemaException, "mock error"
                )
            )

        with self.assertRaises(NoSuchViewException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NoSuchViewException, "mock error")
            )

        with self.assertRaises(NotFoundException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotFoundException, "mock error")
            )

        with self.assertRaises(ViewAlreadyExistsException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    ViewAlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(RuntimeError):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(RuntimeError, "mock error")
            )

        with self.assertRaises(UnsupportedOperationException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    UnsupportedOperationException, "mock error"
                )
            )

        with self.assertRaises(ForbiddenException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(ForbiddenException, "mock error")
            )

        with self.assertRaises(CatalogNotInUseException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    CatalogNotInUseException, "mock error"
                )
            )

        with self.assertRaises(MetalakeNotInUseException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    MetalakeNotInUseException, "mock error"
                )
            )

        with self.assertRaises(NotInUseException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotInUseException, "mock error")
            )

        with self.assertRaises(RESTException):
            VIEW_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_user_error_handler(self):
        with self.assertRaises(NoSuchMetalakeException):
            USER_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchMetalakeException, "mock error"
                )
            )

        with self.assertRaises(NoSuchUserException):
            USER_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NoSuchUserException, "mock error")
            )

        with self.assertRaises(NoSuchRoleException):
            USER_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NoSuchRoleException, "mock error")
            )

        with self.assertRaises(UserAlreadyExistsException):
            USER_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    UserAlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(IllegalArgumentException):
            USER_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalArgumentException, "mock error"
                )
            )

        with self.assertRaises(MetalakeNotInUseException):
            USER_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    MetalakeNotInUseException, "mock error"
                )
            )

        with self.assertRaises(NotFoundException):
            USER_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotFoundException, "mock error")
            )

        with self.assertRaises(RuntimeError):
            USER_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InternalError, "mock error")
            )

        with self.assertRaises(RESTException):
            USER_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_group_error_handler(self):
        with self.assertRaises(NoSuchMetalakeException):
            GROUP_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchMetalakeException, "mock error"
                )
            )

        with self.assertRaises(NoSuchGroupException):
            GROUP_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchGroupException, "mock error"
                )
            )

        with self.assertRaises(NoSuchRoleException):
            GROUP_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NoSuchRoleException, "mock error")
            )

        with self.assertRaises(GroupAlreadyExistsException):
            GROUP_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    GroupAlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(IllegalArgumentException):
            GROUP_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalArgumentException, "mock error"
                )
            )

        with self.assertRaises(MetalakeNotInUseException):
            GROUP_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    MetalakeNotInUseException, "mock error"
                )
            )

        with self.assertRaises(NotFoundException):
            GROUP_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotFoundException, "mock error")
            )

        with self.assertRaises(RuntimeError):
            GROUP_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InternalError, "mock error")
            )

        with self.assertRaises(RESTException):
            GROUP_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_role_error_handler(self):
        with self.assertRaises(IllegalPrivilegeException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalPrivilegeException, "mock error"
                )
            )

        with self.assertRaises(IllegalMetadataObjectException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalMetadataObjectException, "mock error"
                )
            )

        with self.assertRaises(NoSuchMetalakeException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchMetalakeException, "mock error"
                )
            )

        with self.assertRaises(NoSuchRoleException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NoSuchRoleException, "mock error")
            )

        with self.assertRaises(NoSuchMetadataObjectException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchMetadataObjectException, "mock error"
                )
            )

        with self.assertRaises(RoleAlreadyExistsException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    RoleAlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(UnsupportedOperationException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    UnsupportedOperationException, "mock error"
                )
            )

        with self.assertRaises(ForbiddenException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(ForbiddenException, "mock error")
            )

        with self.assertRaises(MetalakeNotInUseException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    MetalakeNotInUseException, "mock error"
                )
            )

        with self.assertRaises(InUseException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InUseException, "mock error")
            )

        with self.assertRaises(RuntimeError):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InternalError, "mock error")
            )

        with self.assertRaises(RESTException):
            ROLE_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

    def test_permission_error_handler(self):
        with self.assertRaises(IllegalPrivilegeException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalPrivilegeException, "mock error"
                )
            )

        with self.assertRaises(IllegalMetadataObjectException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalMetadataObjectException, "mock error"
                )
            )

        with self.assertRaises(IllegalRoleException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalRoleException, "mock error"
                )
            )

        with self.assertRaises(NoSuchMetalakeException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchMetalakeException, "mock error"
                )
            )

        with self.assertRaises(NoSuchUserException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NoSuchUserException, "mock error")
            )

        with self.assertRaises(NoSuchGroupException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchGroupException, "mock error"
                )
            )

        with self.assertRaises(NoSuchRoleException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NoSuchRoleException, "mock error")
            )

        with self.assertRaises(NoSuchMetadataObjectException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchMetadataObjectException, "mock error"
                )
            )

        with self.assertRaises(UnsupportedOperationException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    UnsupportedOperationException, "mock error"
                )
            )

        with self.assertRaises(MetalakeNotInUseException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    MetalakeNotInUseException, "mock error"
                )
            )

        with self.assertRaises(RuntimeError):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(InternalError, "mock error")
            )

        with self.assertRaises(RESTException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

        with self.assertRaises(IllegalArgumentException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalArgumentException, "mock error"
                )
            )

        with self.assertRaises(NotFoundException):
            PERMISSION_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotFoundException, "mock error")
            )

    def test_policy_error_handler_keeps_illegal_role(self):
        with self.assertRaises(IllegalRoleException):
            POLICY_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalRoleException, "mock error"
                )
            )

        with self.assertRaises(IllegalArgumentException) as context:
            POLICY_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalArgumentException, "mock error"
                )
            )
        self.assertIs(type(context.exception), IllegalArgumentException)

    def test_semantic_model_error_handler(self):
        with self.assertRaises(IllegalSemanticModelException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalSemanticModelException, "mock error"
                )
            )

        with self.assertRaises(IllegalArgumentException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    IllegalArgumentException, "mock error"
                )
            )

        with self.assertRaises(NoSuchMetalakeException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchMetalakeException, "mock error"
                )
            )

        with self.assertRaises(NoSuchCatalogException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchCatalogException, "mock error"
                )
            )

        with self.assertRaises(NoSuchSchemaException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchSchemaException, "mock error"
                )
            )

        with self.assertRaises(NoSuchSemanticModelException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    NoSuchSemanticModelException, "mock error"
                )
            )

        with self.assertRaises(NotFoundException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotFoundException, "mock error")
            )

        with self.assertRaises(SemanticModelAlreadyExistsException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    SemanticModelAlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(AlreadyExistsException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    AlreadyExistsException, "mock error"
                )
            )

        with self.assertRaises(UnsupportedOperationException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    UnsupportedOperationException, "mock error"
                )
            )

        with self.assertRaises(ForbiddenException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(ForbiddenException, "mock error")
            )

        with self.assertRaises(CatalogNotInUseException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    CatalogNotInUseException, "mock error"
                )
            )

        with self.assertRaises(MetalakeNotInUseException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(
                    MetalakeNotInUseException, "mock error"
                )
            )

        with self.assertRaises(NotInUseException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(NotInUseException, "mock error")
            )

        with self.assertRaises(RESTException):
            SEMANTIC_MODEL_ERROR_HANDLER.handle(
                ErrorResponse.generate_error_response(Exception, "mock error")
            )

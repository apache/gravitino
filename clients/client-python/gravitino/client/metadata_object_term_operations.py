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


from __future__ import annotations

from collections.abc import Sequence

from gravitino.api.glossary.glossary_term import GlossaryTerm
from gravitino.api.glossary.supports_terms import SupportsTerms
from gravitino.api.metadata_object import MetadataObject
from gravitino.client.generic_glossary_term import GenericGlossaryTerm
from gravitino.dto.requests.terms_associate_request import TermsAssociateRequest
from gravitino.dto.responses.term_response import (
    ObjectTermsResponse,
    TermNamesListResponse,
)
from gravitino.exceptions.handlers.glossary_error_handler import (
    GLOSSARY_ERROR_HANDLER,
)
from gravitino.rest.rest_utils import encode_metadata_object_name, encode_string
from gravitino.utils.http_client import HTTPClient


class MetadataObjectTermOperations(SupportsTerms):
    """Glossary term bindings of a metadata object, composed into objects
    the way MetadataObjectTagOperations provides tag operations."""

    TERM_REQUEST_PATH = "api/metalakes/{}/objects/{}/{}/terms"

    def __init__(
        self,
        metalake_name: str,
        metadata_object: MetadataObject,
        rest_client: HTTPClient,
    ):
        super().__init__()
        self.metalake_name = metalake_name
        self.metadata_object = metadata_object
        self.rest_client = rest_client
        self.term_request_path = MetadataObjectTermOperations.TERM_REQUEST_PATH.format(
            encode_string(metalake_name),
            metadata_object.type().name.lower(),
            encode_metadata_object_name(metadata_object),
        )

    def list_terms(self) -> list[str]:
        response = self.rest_client.get(
            self.term_request_path, error_handler=GLOSSARY_ERROR_HANDLER
        )
        result = TermNamesListResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return result.names()

    def list_terms_info(self) -> list[GlossaryTerm]:
        response = self.rest_client.get(
            self.term_request_path,
            params={"details": "true"},
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        result = ObjectTermsResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return [
            GenericGlossaryTerm(self.metalake_name, term, self.rest_client)
            for term in result.terms()
        ]

    def associate_terms(
        self, terms_to_add: Sequence[str], terms_to_remove: Sequence[str]
    ) -> list[str]:
        request = TermsAssociateRequest.of(terms_to_add, terms_to_remove)
        request.validate()
        response = self.rest_client.post(
            self.term_request_path,
            json=request,
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        result = TermNamesListResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return result.names()

    def list_column_terms(self) -> dict[str, list[GlossaryTerm]]:
        response = self.rest_client.get(
            self.term_request_path,
            params={"details": "true", "children": "true"},
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        result = ObjectTermsResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return {
            child.name(): [
                GenericGlossaryTerm(self.metalake_name, term, self.rest_client)
                for term in child.terms()
            ]
            for child in result.children()
        }

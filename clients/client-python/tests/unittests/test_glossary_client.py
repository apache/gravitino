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

import json
import unittest
from collections import UserList
from io import BytesIO
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

from gravitino.api.authorization.owner import Owner
from gravitino.api.glossary import (
    GlossaryOperations,
    GlossaryTerm,
    TermBinding,
    TermChange,
    TermLink,
    TermMatch,
    TermPublication,
    TermSpec,
)
from gravitino.api.metadata_object import MetadataObject
from gravitino.api.metadata_objects import MetadataObjects
from gravitino.client.generic_glossary_term import GenericGlossaryTerm
from gravitino.client.metadata_object_metric_term_operations import (
    MetadataObjectMetricTermOperations,
)
from gravitino.client.metadata_object_term_operations import (
    MetadataObjectTermOperations,
)
from gravitino.client.gravitino_client import GravitinoClient
from gravitino.client.gravitino_metalake import GravitinoMetalake
from gravitino.constants.error import ErrorConstants
from gravitino.dto.glossary_dto import TermDTO
from gravitino.dto.metalake_dto import MetalakeDTO
from gravitino.dto.requests.term_create_request import TermCreateRequest
from gravitino.dto.requests.term_updates_request import TermUpdatesRequest
from gravitino.dto.responses.term_response import (
    TermListResponse,
    TermNamesListResponse,
    TermResponse,
    TermRevisionListResponse,
)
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
)
from gravitino.rest.rest_utils import encode_string
from gravitino.utils.http_client import HTTPClient


class TestGlossaryClient(unittest.TestCase):
    METALAKE = "lake/with. spaces?&+%"
    NAME = "Net Revenue/US. East,?&+%"

    def setUp(self):
        self.client = HTTPClient("http://localhost:8090")
        self.metalake = GravitinoMetalake(
            MetalakeDTO(self.METALAKE, None, {}, None), self.client
        )
        self.opener_patch = patch("gravitino.utils.http_client.build_opener")
        self.opener = self.opener_patch.start().return_value
        self.addCleanup(self.opener_patch.stop)
        self.path = f"/api/metalakes/{encode_string(self.METALAKE)}/terms"
        self.term_path = f"{self.path}/{encode_string(self.NAME)}"

    def _dto(self, **overrides):
        data = {
            "name": self.NAME,
            "definition": "Revenue after returns",
            "synonyms": ["Net sales"],
            "status": "APPROVED",
            "domains": ["Finance"],
            "broader": ["Revenue"],
            "narrower": ["Online revenue"],
            "related": ["Gross revenue"],
            "contains": ["Returns"],
            "replacedBy": None,
            "links": [{"label": "docs", "url": "https://example.org"}],
            "owner": {"name": "alice", "type": "user"},
            "sourceRef": "source:id",
            "properties": {"p": "value"},
            "version": 2,
            "revisionToken": "opaque",
            "audit": {"creator": "alice", "createTime": "2026-01-01T00:00:00Z"},
            "publication": {
                "termId": "2345678912345678901",
                "revisionId": 2,
                "state": "PUBLISHED",
                "publishedRevisionId": 2,
                "candidateRevisionId": None,
            },
            "matchedBy": [{"word": "sales", "field": "SYNONYM"}],
        }
        data.update(overrides)
        return data

    def _respond(self, body):
        response = MagicMock()
        response.getcode.return_value = 200
        response.read.return_value = json.dumps(body).encode()
        self.opener.open.return_value = response
        self.opener.open.side_effect = None

    def _request(self, method, path, body=None, query=None):
        request = self.opener.open.call_args.args[0]
        self.assertEqual(method, request.get_method())
        self.assertEqual(path, urlsplit(request.full_url).path)
        self.assertEqual(query or {}, parse_qs(urlsplit(request.full_url).query))
        self.assertEqual(body, json.loads(request.data) if request.data else None)
        return request

    def test_snapshot_fields_and_defensive_copies(self):
        dto = TermDTO.from_dict(self._dto())
        term = GenericGlossaryTerm(self.METALAKE, dto, self.client)
        dto._synonyms.append("changed")  # pylint: disable=protected-access
        dto._properties["p"] = "changed"  # pylint: disable=protected-access

        self.assertEqual(self.NAME, term.name())
        self.assertEqual("Revenue after returns", term.definition())
        self.assertEqual(["Net sales"], term.synonyms())
        self.assertEqual(GlossaryTerm.Status.APPROVED, term.status())
        self.assertEqual(["Finance"], term.domains())
        self.assertEqual(["Revenue"], term.broader())
        self.assertEqual(["Online revenue"], term.narrower())
        self.assertEqual(["Gross revenue"], term.related())
        self.assertEqual(["Returns"], term.contains())
        self.assertIsNone(term.replaced_by())
        self.assertEqual([TermLink("docs", "https://example.org")], term.links())
        self.assertEqual("alice", term.owner().name())
        self.assertEqual(Owner.Type.USER, term.owner().type())
        self.assertEqual("source:id", term.source_ref())
        self.assertEqual({"p": "value"}, term.properties())
        self.assertEqual(2, term.version())
        self.assertEqual("opaque", term.revision_token())
        self.assertEqual("alice", term.audit_info().creator())
        self.assertEqual(2345678912345678901, term.publication().term_id)
        self.assertEqual(TermPublication.State.PUBLISHED, term.publication().state)
        self.assertEqual(
            [TermMatch("sales", TermMatch.Field.SYNONYM)], term.matched_by()
        )
        self.assertFalse(term.bindings_included())
        self.assertFalse(term.bindings_truncated())

        term.synonyms().append("changed")
        term.properties()["p"] = "changed"
        self.assertEqual(["Net sales"], term.synonyms())
        self.assertEqual({"p": "value"}, term.properties())
        self.assertEqual(
            term,
            GenericGlossaryTerm(
                self.METALAKE, TermDTO.from_dict(self._dto()), self.client
            ),
        )
        self.assertEqual(
            hash(term),
            hash(
                GenericGlossaryTerm(
                    self.METALAKE, TermDTO.from_dict(self._dto()), self.client
                )
            ),
        )

    def test_partial_snapshot_and_binding_flags(self):
        term = GenericGlossaryTerm(
            self.METALAKE,
            TermDTO.from_dict(
                {
                    "name": "Candidate",
                    "status": "DRAFT",
                    "publication": {
                        "termId": "123",
                        "revisionId": 1,
                        "state": "SUBMITTED",
                        "publishedRevisionId": None,
                        "candidateRevisionId": 1,
                    },
                    "bindings": [],
                    "bindingsTruncated": True,
                }
            ),
            self.client,
        )
        self.assertEqual([], term.synonyms())
        self.assertEqual({}, term.properties())
        self.assertIsNone(term.owner())
        self.assertIsNone(term.audit_info())
        self.assertTrue(term.bindings_included())
        self.assertTrue(term.bindings_truncated())

    def test_list_and_get_terms(self):
        self._respond({"code": 0, "names": [self.NAME, "Cost"]})
        self.assertEqual([self.NAME, "Cost"], self.metalake.list_terms())
        self._request("GET", self.path)

        self._respond({"code": 0, "terms": [self._dto()]})
        terms = self.metalake.list_terms_info()
        self.assertEqual([self.NAME], [term.name() for term in terms])
        self._request("GET", self.path, query={"details": ["true"]})

        self._respond({"code": 0, "term": self._dto()})
        term = self.metalake.get_term(self.NAME, GlossaryTerm.Status.APPROVED)
        self.assertEqual(self.NAME, term.name())
        self._request("GET", self.term_path, query={"status": ["APPROVED"]})

    def test_create_term(self):
        spec = TermSpec(
            name=self.NAME,
            definition="Revenue after returns",
            synonyms=["Net sales"],
            status=GlossaryTerm.Status.DRAFT,
            domains=["Finance"],
            broader=["Revenue"],
            related=["Gross revenue"],
            contains=["Returns"],
            links=[TermLink("docs", "https://example.org")],
            source_ref="source:id",
            properties={"p": "value"},
        )
        self._respond({"code": 0, "term": self._dto(status="DRAFT")})
        term = self.metalake.create_term(spec)
        self.assertEqual(GlossaryTerm.Status.DRAFT, term.status())
        self._request(
            "POST",
            self.path,
            body={
                "name": self.NAME,
                "definition": "Revenue after returns",
                "synonyms": ["Net sales"],
                "status": "DRAFT",
                "domains": ["Finance"],
                "broader": ["Revenue"],
                "related": ["Gross revenue"],
                "contains": ["Returns"],
                "links": [{"label": "docs", "url": "https://example.org"}],
                "sourceRef": "source:id",
                "properties": {"p": "value"},
            },
        )

        # An omitted status must omit the key: the server rejects explicit null.
        self._respond({"code": 0, "term": self._dto()})
        self.metalake.create_term(TermSpec(self.NAME))
        body = json.loads(self.opener.open.call_args.args[0].data)
        self.assertNotIn("status", body)
        self.assertEqual({}, body["properties"])

    def test_alter_term_serializes_all_changes(self):
        changes = (
            TermChange.rename("New name"),
            TermChange.update_definition(None),
            TermChange.set_status(GlossaryTerm.Status.DEPRECATED),
            TermChange.add_synonym("Syn"),
            TermChange.remove_synonym("Old syn"),
            TermChange.add_domain("Finance"),
            TermChange.remove_domain("Sales"),
            TermChange.add_broader("Revenue"),
            TermChange.remove_broader("Income"),
            TermChange.add_related("Gross revenue"),
            TermChange.remove_related("Profit"),
            TermChange.add_contains("Returns"),
            TermChange.remove_contains("Refunds"),
            TermChange.set_replacement("Next"),
            TermChange.clear_replacement("Next"),
            TermChange.update_links([TermLink(None, "https://example.org")]),
            TermChange.set_source_ref(None),
            TermChange.set_property("p", "value"),
            TermChange.remove_property("old"),
        )
        self._respond({"code": 0, "term": self._dto(name="New name")})
        term = self.metalake.alter_term(self.NAME, *changes, expected_revision="opaque")
        self.assertEqual("New name", term.name())
        self._request(
            "PUT",
            self.term_path,
            body={
                "updates": [
                    {"@type": "rename", "newName": "New name"},
                    {"@type": "updateDefinition", "newDefinition": None},
                    {"@type": "setStatus", "status": "DEPRECATED"},
                    {"@type": "addSynonym", "synonym": "Syn"},
                    {"@type": "removeSynonym", "synonym": "Old syn"},
                    {"@type": "addDomain", "domain": "Finance"},
                    {"@type": "removeDomain", "domain": "Sales"},
                    {"@type": "addBroader", "broader": "Revenue"},
                    {"@type": "removeBroader", "broader": "Income"},
                    {"@type": "addRelated", "related": "Gross revenue"},
                    {"@type": "removeRelated", "related": "Profit"},
                    {"@type": "addContains", "contained": "Returns"},
                    {"@type": "removeContains", "contained": "Refunds"},
                    {"@type": "setReplacement", "replacement": "Next"},
                    {"@type": "clearReplacement", "replacement": "Next"},
                    {
                        "@type": "updateLinks",
                        "links": [{"label": None, "url": "https://example.org"}],
                    },
                    {"@type": "setSourceRef", "sourceRef": None},
                    {"@type": "setProperty", "property": "p", "value": "value"},
                    {"@type": "removeProperty", "property": "old"},
                ],
                "expectedRevision": "opaque",
            },
        )

        # Without an expected revision the key is omitted, not sent as null.
        self._respond({"code": 0, "term": self._dto()})
        self.metalake.alter_term(self.NAME, TermChange.rename("Other"))
        body = json.loads(self.opener.open.call_args.args[0].data)
        self.assertNotIn("expectedRevision", body)

        # Request DTOs convert back to the API changes they were built from.
        updates = TermUpdatesRequest.from_changes(changes, "opaque")
        requests = updates._updates  # pylint: disable=protected-access
        for change, update in zip(changes, requests):
            self.assertEqual(change, update.term_change())

    def test_drop_term(self):
        for dropped in (True, False):
            with self.subTest(dropped=dropped):
                self._respond({"code": 0, "dropped": dropped})
                self.assertEqual(dropped, self.metalake.drop_term(self.NAME))
                self._request("DELETE", self.term_path)

    def test_match_terms(self):
        self._respond({"code": 0, "terms": [self._dto()]})
        terms = self.metalake.match_terms(["sales", "revenue"], domain="Finance")
        self.assertEqual([self.NAME], [term.name() for term in terms])
        self.assertEqual(
            [TermMatch("sales", TermMatch.Field.SYNONYM)], terms[0].matched_by()
        )
        self._request(
            "GET",
            self.path,
            query={
                "details": ["true"],
                "match": ["sales", "revenue"],
                "bindings": ["false"],
                "domain": ["Finance"],
            },
        )

        self._respond({"code": 0, "terms": []})
        self.assertEqual(
            [], self.metalake.match_terms(["sales"], include_bindings=True)
        )
        self._request(
            "GET",
            self.path,
            query={
                "details": ["true"],
                "match": ["sales"],
                "bindings": ["true"],
            },
        )

        # Any Sequence of words is accepted, not only list or tuple.
        self._respond({"code": 0, "terms": []})
        self.assertEqual([], self.metalake.match_terms(UserList(["sales"])))
        self._request(
            "GET",
            self.path,
            query={
                "details": ["true"],
                "match": ["sales"],
                "bindings": ["false"],
            },
        )

    def test_relations_and_hierarchy(self):
        self._respond({"code": 0, "terms": [self._dto(name="Revenue")]})
        relations = self.metalake.list_term_relations(
            self.NAME,
            GlossaryOperations.RelationDirection.BROADER,
            GlossaryTerm.Status.APPROVED,
        )
        self.assertEqual(["Revenue"], [term.name() for term in relations])
        self._request(
            "GET",
            self.term_path + "/relations",
            query={"direction": ["BROADER"], "status": ["APPROVED"]},
        )

        self._respond({"code": 0, "terms": [self._dto(name="Online revenue")]})
        hierarchy = self.metalake.get_term_hierarchy(self.NAME)
        self.assertEqual(["Online revenue"], [term.name() for term in hierarchy])
        self._request(
            "GET",
            self.term_path + "/hierarchy",
            query={"direction": ["NARROWER"]},
        )

        self._respond({"code": 0, "terms": []})
        self.metalake.get_term_hierarchy(
            self.NAME,
            GlossaryOperations.HierarchyDirection.BROADER,
            GlossaryTerm.Status.DEPRECATED,
        )
        self._request(
            "GET",
            self.term_path + "/hierarchy",
            query={"direction": ["BROADER"], "status": ["DEPRECATED"]},
        )

    def test_revisions(self):
        self._respond({"code": 0, "revisions": [4, 2]})
        self.assertEqual([4, 2], self.metalake.list_term_revisions(self.NAME))
        self._request("GET", self.term_path + "/revisions", query={"limit": ["100"]})

        self._respond({"code": 0, "revisions": [1]})
        self.assertEqual(
            [1],
            self.metalake.list_term_revisions(self.NAME, before_revision_id=2, limit=1),
        )
        self._request(
            "GET",
            self.term_path + "/revisions",
            query={"limit": ["1"], "beforeRevisionId": ["2"]},
        )

        self._respond(
            {
                "code": 0,
                "term": {
                    "name": "Old name",
                    "status": "APPROVED",
                    "publication": {
                        "termId": "123",
                        "revisionId": 2,
                        "state": "PUBLISHED",
                        "publishedRevisionId": 4,
                        "candidateRevisionId": None,
                    },
                },
            }
        )
        revision = self.metalake.get_term_revision(self.NAME, 2)
        self.assertEqual("Old name", revision.name())
        self.assertEqual(2, revision.publication().revision_id)
        self._request("GET", self.term_path + "/revisions/2")

    def test_responses_require_explicit_arrays(self):
        for response in (
            TermNamesListResponse(0, None),
            TermListResponse(0, None),
            TermResponse.from_dict({"code": 0, "term": None}),
            TermRevisionListResponse(0, None),
            TermRevisionListResponse(0, [0]),
            TermRevisionListResponse(0, [True]),
        ):
            with self.subTest(response=response):
                with self.assertRaises(IllegalArgumentException):
                    response.validate()
        with self.assertRaises(IllegalArgumentException):
            TermNamesListResponse.from_dict({"code": 0, "names": "Revenue"})
        with self.assertRaises(IllegalArgumentException):
            TermRevisionListResponse.from_dict({"code": 0, "revisions": ["1"]})

    def test_validation_before_http(self):
        operations = (
            self.metalake.get_term,
            self.metalake.drop_term,
            lambda name: self.metalake.alter_term(name, TermChange.rename("new")),
            lambda name: self.metalake.list_term_relations(
                name, GlossaryOperations.RelationDirection.RELATED
            ),
            self.metalake.get_term_hierarchy,
            self.metalake.list_term_revisions,
            lambda name: self.metalake.get_term_revision(name, 1),
        )
        for name in (None, "", " ", ".", ".."):
            for operation in operations:
                with self.subTest(name=name, operation=operation):
                    with self.assertRaises(IllegalArgumentException):
                        operation(name)

        invalid_calls = (
            lambda: self.metalake.get_term(self.NAME, "APPROVED"),
            lambda: self.metalake.create_term("Revenue"),
            lambda: self.metalake.create_term(TermSpec(" ")),
            lambda: self.metalake.alter_term(self.NAME),
            lambda: self.metalake.alter_term(self.NAME, object()),
            lambda: self.metalake.alter_term(
                self.NAME, TermChange.rename(" "), expected_revision="token"
            ),
            lambda: self.metalake.alter_term(
                self.NAME, TermChange.rename("new"), expected_revision=" "
            ),
            lambda: self.metalake.match_terms([]),
            lambda: self.metalake.match_terms("sales"),
            lambda: self.metalake.match_terms([" "]),
            lambda: self.metalake.match_terms(["word"] * 21),
            lambda: self.metalake.match_terms(["sales"], domain=" "),
            lambda: self.metalake.match_terms(["sales"], include_bindings="yes"),
            lambda: self.metalake.list_term_relations(self.NAME, "BROADER"),
            lambda: self.metalake.get_term_hierarchy(self.NAME, "RELATED"),
            lambda: self.metalake.list_term_revisions(self.NAME, limit=0),
            lambda: self.metalake.list_term_revisions(self.NAME, limit=101),
            lambda: self.metalake.list_term_revisions(self.NAME, before_revision_id=0),
            lambda: self.metalake.get_term_revision(self.NAME, 0),
            lambda: self.metalake.get_term_revision(self.NAME, True),
        )
        for call in invalid_calls:
            with self.subTest(call=call):
                with self.assertRaises(IllegalArgumentException):
                    call()
        self.opener.open.assert_not_called()

    def test_http_error_mapping(self):
        cases = (
            (404, ErrorConstants.NOT_FOUND_CODE, NoSuchTermException),
            (404, ErrorConstants.NOT_FOUND_CODE, NoSuchDomainException),
            (404, ErrorConstants.NOT_FOUND_CODE, NoSuchMetalakeException),
            (404, ErrorConstants.NOT_FOUND_CODE, NoSuchMetadataObjectException),
            (403, ErrorConstants.FORBIDDEN_CODE, ForbiddenException),
            (400, ErrorConstants.ILLEGAL_ARGUMENTS_CODE, IllegalArgumentException),
            (400, ErrorConstants.ILLEGAL_ARGUMENTS_CODE, LookupTooBroadException),
            (409, ErrorConstants.ALREADY_EXISTS_CODE, TermAlreadyExistsException),
            (
                409,
                ErrorConstants.OPTIMISTIC_LOCK_CONFLICT_CODE,
                TermVersionConflictException,
            ),
            (409, ErrorConstants.NOT_IN_USE_CODE, MetalakeNotInUseException),
            (500, ErrorConstants.INTERNAL_ERROR_CODE, RuntimeError),
        )
        for http_status, code, exception in cases:
            with self.subTest(exception=exception):
                error = {
                    "code": code,
                    "type": exception.__name__,
                    "message": "server error",
                    "stack": None,
                }
                self.opener.open.side_effect = HTTPError(
                    "url", http_status, "error", {}, BytesIO(json.dumps(error).encode())
                )
                with self.assertRaisesRegex(exception, "server error"):
                    self.metalake.get_term(self.NAME)

    def test_dto_serialization_and_request_validation(self):
        request = TermCreateRequest.from_spec(TermSpec(self.NAME))
        request.validate()
        body = json.loads(request.to_json())
        self.assertNotIn("status", body)

        for invalid in (
            TermCreateRequest(" "),
            TermCreateRequest(self.NAME, _status="APPROVED"),
            TermCreateRequest(self.NAME, _synonyms=[" "]),
            TermCreateRequest(self.NAME, _properties={"p": None}),
            TermUpdatesRequest(None),
            TermUpdatesRequest([None]),
            TermUpdatesRequest([], " "),
        ):
            with self.subTest(invalid=invalid):
                with self.assertRaises(IllegalArgumentException):
                    invalid.validate()

    def test_client_exposes_metalake_glossary_operations(self):
        with patch.object(GravitinoClient, "__init__", return_value=None):
            client = GravitinoClient("http://localhost:8090", self.METALAKE)
        with patch.object(client, "get_metalake", return_value=self.metalake):
            self._respond({"code": 0, "names": [self.NAME]})
            self.assertEqual([self.NAME], client.list_terms())
            self._respond({"code": 0, "terms": [self._dto()]})
            self.assertEqual(self.NAME, client.list_terms_info()[0].name())
            self._respond({"code": 0, "term": self._dto()})
            self.assertEqual(self.NAME, client.get_term(self.NAME).name())
            self.assertEqual(self.NAME, client.create_term(TermSpec(self.NAME)).name())
            self.assertEqual(
                self.NAME,
                client.alter_term(self.NAME, TermChange.rename(self.NAME)).name(),
            )
            self._respond({"code": 0, "dropped": True})
            self.assertTrue(client.drop_term(self.NAME))
            self._respond({"code": 0, "terms": [self._dto()]})
            self.assertEqual(self.NAME, client.match_terms(["sales"])[0].name())
            self.assertEqual(
                self.NAME,
                client.list_term_relations(
                    self.NAME, GlossaryOperations.RelationDirection.RELATED
                )[0].name(),
            )
            self.assertEqual(self.NAME, client.get_term_hierarchy(self.NAME)[0].name())
            self._respond({"code": 0, "revisions": [2]})
            self.assertEqual([2], client.list_term_revisions(self.NAME))
            self._respond({"code": 0, "term": self._dto()})
            self.assertEqual(self.NAME, client.get_term_revision(self.NAME, 2).name())

    def _table_terms(self):
        table = MetadataObjects.of("cat.schema.tbl", MetadataObject.Type.TABLE)
        return MetadataObjectTermOperations("lake", table, self.client)

    def test_object_term_bindings(self):
        operations = self._table_terms()
        path = "/api/metalakes/lake/objects/table/cat.schema.tbl/terms"

        self._respond({"code": 0, "names": ["Revenue"]})
        self.assertEqual(["Revenue"], operations.list_terms())
        self._request("GET", path)

        self._respond({"code": 0, "terms": [self._dto()], "children": []})
        terms = operations.list_terms_info()
        self.assertEqual([self.NAME], [term.name() for term in terms])
        self._request("GET", path, query={"details": ["true"]})

        self._respond({"code": 0, "names": ["Revenue", "Cost"]})
        self.assertEqual(
            ["Revenue", "Cost"],
            operations.associate_terms(["Cost"], ["Old"]),
        )
        self._request(
            "POST",
            path,
            body={"termsToAdd": ["Cost"], "termsToRemove": ["Old"]},
        )

        with self.assertRaises(IllegalArgumentException):
            operations.associate_terms([" "], [])
        with self.assertRaises(IllegalArgumentException):
            operations.associate_terms(None, None)
        with self.assertRaises(IllegalArgumentException):
            operations.associate_terms("Cost", [])

    def test_list_column_terms(self):
        operations = self._table_terms()
        self._respond(
            {
                "code": 0,
                "terms": [],
                "children": [{"name": "amount", "terms": [self._dto()]}],
            }
        )
        column_terms = operations.list_column_terms()
        self.assertEqual(["amount"], list(column_terms))
        self.assertEqual(self.NAME, column_terms["amount"][0].name())
        self._request(
            "GET",
            "/api/metalakes/lake/objects/table/cat.schema.tbl/terms",
            query={"details": ["true"], "children": ["true"]},
        )

    def test_metric_term_bindings(self):
        model = MetadataObjects.of(
            "cat.schema.model", MetadataObject.Type.SEMANTIC_MODEL
        )
        operations = MetadataObjectMetricTermOperations("lake", model, self.client)
        path = (
            "/api/metalakes/lake/objects/semantic_model/cat.schema.model"
            "/metrics/revenue%2Fnet/terms"
        )

        self._respond({"code": 0, "names": ["Revenue"]})
        self.assertEqual(["Revenue"], operations.list_metric_terms("revenue/net"))
        self._request("GET", path)

        self._respond({"code": 0, "terms": [self._dto()]})
        terms = operations.list_metric_terms_info("revenue/net")
        self.assertEqual([self.NAME], [term.name() for term in terms])
        self._request("GET", path, query={"details": ["true"]})

        self._respond({"code": 0, "names": []})
        self.assertEqual(
            [], operations.associate_metric_terms("revenue/net", [], ["Revenue"])
        )
        self._request(
            "POST",
            path,
            body={"termsToAdd": [], "termsToRemove": ["Revenue"]},
        )

    def test_list_term_bindings_and_snapshot_preview(self):
        binding = {
            "kind": "IMPLEMENTED_BY",
            "object": {"fullName": "cat.schema.tbl", "type": "table"},
        }
        used_by = {
            "kind": "USED_BY",
            "object": {"fullName": "cat.schema.model", "type": "semantic_model"},
            "metric": "revenue",
        }
        self._respond({"code": 0, "bindings": [binding, used_by]})
        bindings = self.metalake.list_term_bindings(
            self.NAME,
            kind=TermBinding.Kind.IMPLEMENTED_BY,
            types=[MetadataObject.Type.TABLE, MetadataObject.Type.SEMANTIC_MODEL],
            status=GlossaryTerm.Status.APPROVED,
        )
        self.assertEqual(2, len(bindings))
        self.assertEqual(TermBinding.Kind.IMPLEMENTED_BY, bindings[0].kind())
        self.assertEqual("tbl", bindings[0].metadata_object().name())
        self.assertIsNone(bindings[0].metric())
        self.assertEqual("revenue", bindings[1].metric())
        self._request(
            "GET",
            f"{self.term_path}/objects",
            query={
                "kind": ["IMPLEMENTED_BY"],
                "types": ["TABLE", "SEMANTIC_MODEL"],
                "status": ["APPROVED"],
            },
        )

        dto = TermDTO.from_dict(self._dto(bindings=[binding], bindingsTruncated=True))
        term = GenericGlossaryTerm(self.METALAKE, dto, self.client)
        self.assertTrue(term.bindings_included())
        self.assertTrue(term.bindings_truncated())
        self.assertEqual(bindings[:1], term.bindings())

        with self.assertRaises(IllegalArgumentException):
            TermBinding.used_by(
                MetadataObjects.of("cat.schema.tbl", MetadataObject.Type.TABLE),
                "revenue",
            )


if __name__ == "__main__":
    unittest.main()

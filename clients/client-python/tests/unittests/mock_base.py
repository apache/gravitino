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
import typing as tp
from contextlib import contextmanager
from http.client import HTTPResponse
from unittest.mock import MagicMock, Mock, patch

from gravitino import Catalog, Fileset, GravitinoMetalake
from gravitino.api.policy.policy_change import PolicyChange
from gravitino.api.tag.tag_change import TagChange
from gravitino.client.dto_converters import DTOConverters
from gravitino.client.fileset_catalog import FilesetCatalog
from gravitino.client.generic_fileset import GenericFileset
from gravitino.client.generic_model_catalog import GenericModelCatalog
from gravitino.dto.audit_dto import AuditDTO
from gravitino.dto.fileset_dto import FilesetDTO
from gravitino.dto.metalake_dto import MetalakeDTO
from gravitino.dto.model_dto import ModelDTO
from gravitino.dto.policy_dto import AccessControlContentDTO, PolicyDTO
from gravitino.dto.schema_dto import SchemaDTO
from gravitino.dto.tag_dto import TagDTO
from gravitino.namespace import Namespace
from gravitino.utils import Response
from gravitino.utils.http_client import HTTPClient


def build_schema_dto(
    name: str = "demo_schema",
    comment: str = "This is a demo schema.",
    properties: tp.Optional[dict[str, str]] = None,
) -> SchemaDTO:
    """
    Build a schema DTO for testing.

    Args:
        name (str, optional): The name of the schema. Defaults to "demo_schema".
        comment (str, optional): The comment for the schema. Defaults to "This is a demo model.".
        properties (tp.Optional[dict[str, str]], optional): The properties for the schema.

    Returns:
        SchemaDTO: The built schema DTO.
    """
    if properties is None:
        properties = {
            "key1": "value1",
            "key2": "value2",
        }
    return SchemaDTO.from_dict(
        {
            "name": name,
            "comment": comment,
            "properties": properties,
            "audit": build_audit_info().to_dict(),
        }
    )


def build_model_dto(
    name: str = "demo_model",
    comment: str = "This is a demo model.",
    properties: tp.Optional[dict[str, str]] = None,
    latest_version: int = 1,
) -> ModelDTO:
    """
    Build a model DTO for testing.

    Args:
        name (str, optional): The name of the model. Defaults to "demo_model".
        comment (str, optional): The comment for the model. Defaults to "This is a demo model.".
        properties (tp.Optional[dict[str, str]], optional): The properties for the model.
        latest_version (int, optional): The latest version of the model. Defaults to 1.

    Returns:
        ModelDTO: The built model DTO.
    """
    if properties is None:
        properties = {
            "key1": "value1",
            "key2": "value2",
        }
    return ModelDTO.from_dict(
        {
            "name": name,
            "comment": comment,
            "properties": properties,
            "latestVersion": latest_version,
            "audit": build_audit_info().to_dict(),
        }
    )


def build_tag_dto(
    name: str = "tagA",
    comment: str = "commentA",
    properties: tp.Optional[dict[str, str]] = None,
    allowed_values: tp.Optional[list[str]] = None,
    assignment_values: tp.Optional[list[str]] = None,
) -> TagDTO:
    if properties is None:
        properties = {
            "key1": "value1",
            "key2": "value2",
        }

    return (
        TagDTO.builder()
        .name(name)
        .comment(comment)
        .properties(properties)
        .allowed_values(allowed_values)
        .assignment_values(assignment_values)
        .audit_info(build_audit_info())
        .inherited(False)
        .build()
    )


def build_audit_info() -> AuditDTO:
    return AuditDTO(
        _creator="test",
        _create_time="2022-01-01T00:00:00Z",
        _last_modifier="test",
        _last_modified_time="2024-04-05T10:10:35.218Z",
    )


def mock_load_metalake():
    audit_dto = AuditDTO(
        _creator="test",
        _create_time="2022-01-01T00:00:00Z",
        _last_modifier="test",
        _last_modified_time="2024-04-05T10:10:35.218Z",
    )
    metalake_dto = MetalakeDTO(
        _name="metalake_demo",
        _comment="this is test",
        _properties={"k": "v"},
        _audit=audit_dto,
    )
    return GravitinoMetalake(
        metalake_dto, HTTPClient("http://localhost:9090", is_debug=True)
    )


def mock_load_catalog(name: str):
    audit_dto = AuditDTO(
        _creator="test",
        _create_time="2022-01-01T00:00:00Z",
        _last_modifier="test",
        _last_modified_time="2024-04-05T10:10:35.218Z",
    )

    namespace = Namespace.of("metalake_demo")

    catalog = None
    if name == "fileset_catalog":
        catalog = FilesetCatalog(
            namespace=namespace,
            name=name,
            catalog_type=Catalog.Type.FILESET,
            provider="hadoop",
            comment="this is test",
            properties={"k": "v"},
            audit=audit_dto,
            rest_client=HTTPClient("http://localhost:9090", is_debug=True),
        )
    elif name == "model_catalog":
        catalog = GenericModelCatalog(
            namespace=namespace,
            name=name,
            catalog_type=Catalog.Type.MODEL,
            provider="hadoop",
            comment="this is test",
            properties={"k": "v"},
            audit=audit_dto,
            rest_client=HTTPClient("http://localhost:9090", is_debug=True),
        )
    else:
        raise ValueError(f"Unknown catalog name: {name}")

    return catalog


def mock_load_fileset(name: str, location: str):
    audit_dto = AuditDTO(
        _creator="test",
        _create_time="2022-01-01T00:00:00Z",
        _last_modifier="test",
        _last_modified_time="2024-04-05T10:10:35.218Z",
    )
    fileset = FilesetDTO(
        _name=name,
        _type=Fileset.Type.MANAGED,
        _comment="this is test",
        _properties={
            "k": "v",
            Fileset.PROPERTY_DEFAULT_LOCATION_NAME: Fileset.LOCATION_NAME_UNKNOWN,
        },
        _storage_locations={Fileset.LOCATION_NAME_UNKNOWN: location},
        _audit=audit_dto,
    )
    return GenericFileset(
        fileset,
        HTTPClient("http://localhost:9090", is_debug=True),
        Namespace.of("metalake_demo", "fileset_catalog", "tmp"),
    )


def mock_load_schema(name: str):
    audit_dto = AuditDTO(
        _creator="test",
        _create_time="2022-01-01T00:00:00Z",
        _last_modifier="test",
        _last_modified_time="2024-04-05T10:10:35.218Z",
    )
    schema = SchemaDTO(
        _name=name,
        _comment="this is schema test",
        _properties={"schema-prop": "schema-val"},
        _audit=audit_dto,
    )
    mock_schema = MagicMock()
    mock_schema.properties.return_value = schema.properties()
    mock_schema.get_secrets.return_value = {}
    return mock_schema


def mock_data(cls):
    @patch(
        "gravitino.client.generic_fileset.GenericFileset.get_secrets",
        return_value={},
    )
    @patch(
        "gravitino.client.fileset_catalog.FilesetCatalog.get_secrets",
        return_value={},
    )
    @patch(
        "gravitino.client.gravitino_client_base.GravitinoClientBase.load_metalake",
        return_value=mock_load_metalake(),
    )
    @patch(
        "gravitino.client.gravitino_metalake.GravitinoMetalake.load_catalog",
        side_effect=mock_load_catalog,
    )
    @patch(
        "gravitino.client.fileset_catalog.FilesetCatalog.load_fileset",
        return_value=mock_load_fileset("fileset", ""),
    )
    @patch(
        "gravitino.client.fileset_catalog.FilesetCatalog.load_schema",
        side_effect=mock_load_schema,
    )
    @patch(
        "gravitino.client.gravitino_client_base.GravitinoClientBase.check_version",
        return_value=True,
    )
    class Wrapper(cls):
        pass

    return Wrapper


def mock_name_identifier_json(name, namespace):
    return json.dumps({"name": name, "namespace": namespace}).encode("utf-8")


class MockTagRepo:
    def __init__(self) -> None:
        self.tag_store = {
            "tagA": build_tag_dto("tagA", "mock tag A"),
            "tagB": build_tag_dto("tagB", "mock tag B"),
        }

    def mock_list_tags(self) -> list[str]:
        return list(self.tag_store.keys())

    def mock_list_tags_info(self) -> list[TagDTO]:
        return list(self.tag_store.values())

    def mock_get_tag(self, tag_name: str) -> TagDTO:
        if tag_name not in self.tag_store:
            raise ValueError(f"Tag {tag_name} does not exist")
        return self.tag_store[tag_name]

    def mock_create_tag(
        self,
        tag_name: str,
        comment: str = "",
        properties=None,
        allowed_values=None,
    ) -> TagDTO:
        if tag_name in self.tag_store:
            raise ValueError(f"Tag {tag_name} already exists")
        self.tag_store[tag_name] = build_tag_dto(
            tag_name, comment, properties, allowed_values
        )
        return self.tag_store[tag_name]

    def mock_alter_tag(self, tag_name: str, *changes) -> TagDTO:
        if tag_name not in self.tag_store:
            raise ValueError(f"Tag {tag_name} does not exist")

        for change in changes:
            current_tag_obj = self.tag_store[tag_name]

            if isinstance(change, TagChange.RenameTag):
                self.tag_store[change.new_name] = build_tag_dto(
                    change.new_name,
                    current_tag_obj.comment(),
                    dict(current_tag_obj.properties()),
                )
                del self.tag_store[tag_name]
                tag_name = change.new_name

            elif isinstance(change, TagChange.UpdateTagComment):
                self.tag_store[tag_name] = build_tag_dto(
                    current_tag_obj.name(),
                    change.new_comment,
                    dict(current_tag_obj.properties()),
                )

            elif isinstance(change, TagChange.RemoveProperty):
                new_properties = dict(current_tag_obj.properties())
                new_properties.pop(change.removed_property, None)

                self.tag_store[tag_name] = build_tag_dto(
                    current_tag_obj.name(),
                    current_tag_obj.comment(),
                    new_properties,
                )

            elif isinstance(change, TagChange.SetProperty):
                new_properties = dict(current_tag_obj.properties())
                new_properties[change.name] = change.value

                self.tag_store[tag_name] = build_tag_dto(
                    current_tag_obj.name(),
                    current_tag_obj.comment(),
                    new_properties,
                )

            else:
                raise ValueError(f"Unknown tag change type: {change}")

        return self.tag_store[tag_name]

    def mock_delete_tag(self, tag_name: str, force: bool = False) -> bool:
        if tag_name not in self.tag_store:
            return False
        del self.tag_store[tag_name]
        return True


@contextmanager
def mock_tag_methods():
    repo = MockTagRepo()

    with patch.multiple(
        GravitinoMetalake,
        list_tags=MagicMock(side_effect=repo.mock_list_tags),
        list_tags_info=MagicMock(side_effect=repo.mock_list_tags_info),
        get_tag=MagicMock(side_effect=repo.mock_get_tag),
        create_tag=MagicMock(side_effect=repo.mock_create_tag),
        alter_tag=MagicMock(side_effect=repo.mock_alter_tag),
        delete_tag=MagicMock(side_effect=repo.mock_delete_tag),
    ) as mocks:
        yield mocks, repo


def build_policy_dto(
    name: str = "policyA",
    comment: str = "commentA",
    policy_type: str = "system_access_control",
    content=None,
    enabled: bool = True,
) -> PolicyDTO:
    if content is None:
        content = AccessControlContentDTO.from_dict(
            {"privileges": ["select_table"], "applicableRoles": ["analyst"]},
            infer_missing=True,
        )

    return (
        PolicyDTO.builder()
        .name(name)
        .comment(comment)
        .policy_type(policy_type)
        .enabled(enabled)
        .content(content)
        .audit_info(build_audit_info())
        .inherited(False)
        .build()
    )


def _rebuild_policy_dto(policy_dto: PolicyDTO, **overrides) -> PolicyDTO:
    values = {
        "_name": policy_dto.name(),
        "_policy_type": policy_dto.policy_type(),
        "_content": policy_dto.content(),
        "_comment": policy_dto.comment(),
        "_enabled": policy_dto.enabled(),
        "_inherited": policy_dto.inherited(),
        "_audit": policy_dto.audit_info(),
    }
    values.update(overrides)
    return PolicyDTO(**values)


class MockPolicyRepo:
    def __init__(self) -> None:
        self.policy_store = {
            "policyA": build_policy_dto("policyA", "mock policy A"),
            "policyB": build_policy_dto("policyB", "mock policy B"),
        }

    def mock_list_policies(self) -> list[str]:
        return list(self.policy_store.keys())

    def mock_list_policy_infos(self) -> list[PolicyDTO]:
        return list(self.policy_store.values())

    def mock_get_policy(self, policy_name: str) -> PolicyDTO:
        if policy_name not in self.policy_store:
            raise ValueError(f"Policy {policy_name} does not exist")
        return self.policy_store[policy_name]

    def mock_create_policy(
        self,
        policy_name: str,
        policy_type: str = "system_access_control",
        comment: str = "",
        enabled: bool = True,
        content=None,
    ) -> PolicyDTO:
        if policy_name in self.policy_store:
            raise ValueError(f"Policy {policy_name} already exists")
        content_dto = None
        if content is not None:
            content_dto = DTOConverters.to_policy_content_dto(content)
        self.policy_store[policy_name] = build_policy_dto(
            policy_name, comment, policy_type, content_dto, enabled
        )
        return self.policy_store[policy_name]

    def mock_alter_policy(self, policy_name: str, *changes) -> PolicyDTO:
        if policy_name not in self.policy_store:
            raise ValueError(f"Policy {policy_name} does not exist")

        for change in changes:
            current_policy_obj = self.policy_store[policy_name]

            if isinstance(change, PolicyChange.RenamePolicy):
                self.policy_store[change.new_name] = _rebuild_policy_dto(
                    current_policy_obj, _name=change.new_name
                )
                del self.policy_store[policy_name]
                policy_name = change.new_name

            elif isinstance(change, PolicyChange.UpdatePolicyComment):
                self.policy_store[policy_name] = _rebuild_policy_dto(
                    current_policy_obj, _comment=change.new_comment
                )

            elif isinstance(change, PolicyChange.UpdateContent):
                self.policy_store[policy_name] = _rebuild_policy_dto(
                    current_policy_obj,
                    _policy_type=change.policy_type,
                    _content=DTOConverters.to_policy_content_dto(change.content),
                )

            else:
                raise ValueError(f"Unknown policy change type: {change}")

        return self.policy_store[policy_name]

    def mock_delete_policy(self, policy_name: str, force: bool = False) -> bool:
        if policy_name not in self.policy_store:
            return False
        del self.policy_store[policy_name]
        return True

    def mock_enable_policy(self, policy_name: str) -> None:
        self.policy_store[policy_name] = _rebuild_policy_dto(
            self.mock_get_policy(policy_name), _enabled=True
        )

    def mock_disable_policy(self, policy_name: str) -> None:
        self.policy_store[policy_name] = _rebuild_policy_dto(
            self.mock_get_policy(policy_name), _enabled=False
        )


@contextmanager
def mock_policy_methods():
    repo = MockPolicyRepo()

    with patch.multiple(
        GravitinoMetalake,
        list_policies=MagicMock(side_effect=repo.mock_list_policies),
        list_policy_infos=MagicMock(side_effect=repo.mock_list_policy_infos),
        get_policy=MagicMock(side_effect=repo.mock_get_policy),
        create_policy=MagicMock(side_effect=repo.mock_create_policy),
        alter_policy=MagicMock(side_effect=repo.mock_alter_policy),
        delete_policy=MagicMock(side_effect=repo.mock_delete_policy),
        enable_policy=MagicMock(side_effect=repo.mock_enable_policy),
        disable_policy=MagicMock(side_effect=repo.mock_disable_policy),
    ) as mocks:
        yield mocks, repo


def mock_http_response(json_str: str) -> Response:
    mock_http_resp = Mock(HTTPResponse)
    mock_http_resp.getcode.return_value = 200
    mock_http_resp.read.return_value = json_str.encode("utf-8")
    mock_http_resp.info.return_value = None
    mock_http_resp.url = None
    mock_resp = Response(mock_http_resp)
    return mock_resp

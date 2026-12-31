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

from gravitino.api.authorization.privileges import Privilege
from gravitino.api.authorization.securable_objects import SecurableObject
from gravitino.api.catalog import Catalog
from gravitino.api.catalog_change import CatalogChange
from gravitino.api.job.job_template import JobTemplate, JobType
from gravitino.api.job.job_template_change import (
    JobTemplateChange,
    RenameJobTemplate,
    ShellTemplateUpdate,
    SparkTemplateUpdate,
    TemplateUpdate,
    UpdateJobTemplate,
    UpdateJobTemplateComment,
)
from gravitino.api.job.shell_job_template import ShellJobTemplate
from gravitino.api.job.spark_job_template import SparkJobTemplate
from gravitino.api.metalake_change import MetalakeChange
from gravitino.api.policy.policy_change import PolicyChange
from gravitino.api.policy.policy_content import (
    AccessControlContent,
    ColumnMaskContent,
    IcebergDataCompactionContent,
    IcebergOrphanFileRemovalContent,
    IcebergRewriteManifestsContent,
    IcebergSnapshotExpirationContent,
    PolicyContent,
    RowFilterContent,
)
from gravitino.api.policy.policy_contents import PolicyContents
from gravitino.api.tag.tag_change import TagChange
from gravitino.client.base_schema_catalog import BaseSchemaCatalog
from gravitino.client.fileset_catalog import FilesetCatalog
from gravitino.client.generic_model_catalog import GenericModelCatalog
from gravitino.client.relational_catalog import RelationalCatalog
from gravitino.dto.authorization.privilege_dto import PrivilegeDTO
from gravitino.dto.authorization.securable_object_dto import SecurableObjectDTO
from gravitino.dto.catalog_dto import CatalogDTO
from gravitino.dto.job.job_template_dto import JobTemplateDTO
from gravitino.dto.job.shell_job_template_dto import ShellJobTemplateDTO
from gravitino.dto.job.shell_template_update_dto import ShellTemplateUpdateDTO
from gravitino.dto.job.spark_job_template_dto import SparkJobTemplateDTO
from gravitino.dto.job.spark_template_update_dto import SparkTemplateUpdateDTO
from gravitino.dto.job.template_update_dto import TemplateUpdateDTO
from gravitino.dto.policy_dto import (
    AccessControlContentDTO,
    ColumnMaskContentDTO,
    CustomContentDTO,
    IcebergCompactionContentDTO,
    IcebergOrphanFileRemovalContentDTO,
    IcebergRewriteManifestsContentDTO,
    IcebergSnapshotExpirationContentDTO,
    PolicyContentDTO,
    RowFilterContentDTO,
)
from gravitino.dto.requests.catalog_update_request import CatalogUpdateRequest
from gravitino.dto.requests.job_template_update_request import (
    JobTemplateUpdateRequest,
    RenameJobTemplateRequest,
    UpdateJobTemplateCommentRequest,
    UpdateJobTemplateContentRequest,
)
from gravitino.dto.requests.metalake_update_request import MetalakeUpdateRequest
from gravitino.dto.requests.policy_update_request import (
    PolicyUpdateRequest,
    PolicyUpdateRequestBase,
)
from gravitino.dto.requests.tag_update_request import (
    TagUpdateRequest,
    TagUpdateRequestBase,
)
from gravitino.exceptions.base import IllegalArgumentException
from gravitino.namespace import Namespace
from gravitino.utils import HTTPClient


class DTOConverters:
    """Utility class for converting between DTOs and domain objects."""

    @staticmethod
    def to_metalake_update_request(change: MetalakeChange) -> object:
        # Assuming MetalakeUpdateRequest has similar nested class structure for requests
        if isinstance(change, MetalakeChange.RenameMetalake):
            return MetalakeUpdateRequest.RenameMetalakeRequest(change.new_name())
        if isinstance(change, MetalakeChange.UpdateMetalakeComment):
            return MetalakeUpdateRequest.UpdateMetalakeCommentRequest(
                change.new_comment()
            )
        if isinstance(change, MetalakeChange.SetProperty):
            return MetalakeUpdateRequest.SetMetalakePropertyRequest(
                change.property(), change.value()
            )
        if isinstance(change, MetalakeChange.RemoveProperty):
            return MetalakeUpdateRequest.RemoveMetalakePropertyRequest(
                change.property()
            )

        raise ValueError(f"Unknown change type: {type(change).__name__}")

    @staticmethod
    def to_catalog(metalake: str, catalog: CatalogDTO, client: HTTPClient):
        namespace = Namespace.of(metalake)
        if catalog.type() == Catalog.Type.FILESET:
            return FilesetCatalog(
                namespace=namespace,
                name=catalog.name(),
                catalog_type=catalog.type(),
                provider=catalog.provider(),
                comment=catalog.comment(),
                properties=catalog.properties(),
                audit=catalog.audit_info(),
                rest_client=client,
            )

        if catalog.type() == Catalog.Type.MODEL:
            return GenericModelCatalog(
                namespace=namespace,
                name=catalog.name(),
                catalog_type=catalog.type(),
                provider=catalog.provider(),
                comment=catalog.comment(),
                properties=catalog.properties(),
                audit=catalog.audit_info(),
                rest_client=client,
            )
        if catalog.type() == Catalog.Type.RELATIONAL:
            return RelationalCatalog(
                catalog_namespace=namespace,
                name=catalog.name(),
                catalog_type=catalog.type(),
                provider=catalog.provider(),
                comment=catalog.comment(),
                properties=catalog.properties(),
                audit=catalog.audit_info(),
                rest_client=client,
            )

        if catalog.type() == Catalog.Type.MESSAGING:
            return BaseSchemaCatalog(
                catalog_namespace=namespace,
                name=catalog.name(),
                catalog_type=catalog.type(),
                provider=catalog.provider(),
                comment=catalog.comment(),
                properties=catalog.properties(),
                audit=catalog.audit_info(),
                rest_client=client,
            )

        raise NotImplementedError("Unsupported catalog type: " + str(catalog.type()))

    @staticmethod
    def to_catalog_update_request(change: CatalogChange):
        if isinstance(change, CatalogChange.RenameCatalog):
            return CatalogUpdateRequest.RenameCatalogRequest(change.new_name())
        if isinstance(change, CatalogChange.UpdateCatalogComment):
            return CatalogUpdateRequest.UpdateCatalogCommentRequest(
                change.new_comment()
            )
        if isinstance(change, CatalogChange.SetProperty):
            # TODO
            # pylint: disable=too-many-function-args
            return CatalogUpdateRequest.SetCatalogPropertyRequest(
                change.property(), change.value()
            )
        if isinstance(change, CatalogChange.RemoveProperty):
            return CatalogUpdateRequest.RemoveCatalogPropertyRequest(
                change.get_property()
            )
        if isinstance(change, CatalogChange.SetSecretBinding):
            binding = change.binding()
            return CatalogUpdateRequest.SetCatalogSecretBindingRequest(
                change.property(), binding.provider, binding.plaintext
            )
        if isinstance(change, CatalogChange.SetSecretReference):
            reference = change.reference()
            return CatalogUpdateRequest.SetCatalogSecretReferenceRequest(
                change.property(), reference.provider, reference.attributes
            )

        raise ValueError(f"Unknown change type: {type(change).__name__}")

    @staticmethod
    def _to_shell_job_template_dto(dto: JobTemplateDTO) -> ShellJobTemplateDTO:
        if isinstance(dto, ShellJobTemplateDTO):
            return dto

        raise TypeError(
            f"The provided JobTemplateDTO is not of type ShellJobTemplateDTO: {type(dto)}"
        )

    @staticmethod
    def _to_spark_job_template_dto(dto: JobTemplateDTO) -> SparkJobTemplateDTO:
        if isinstance(dto, SparkJobTemplateDTO):
            return dto

        raise TypeError(
            f"The provided JobTemplateDTO is not of type SparkJobTemplateDTO: {type(dto)}"
        )

    @staticmethod
    def to_shell_job_template(template: JobTemplate) -> ShellJobTemplate:
        if isinstance(template, ShellJobTemplate):
            return template

        raise TypeError(
            f"The provided JobTemplate is not of type ShellJobTemplate: {type(template)}"
        )

    @staticmethod
    def to_spark_job_template(template: JobTemplate) -> SparkJobTemplate:
        if isinstance(template, SparkJobTemplate):
            return template

        raise TypeError(
            f"The provided JobTemplate is not of type SparkJobTemplate: {type(template)}"
        )

    @staticmethod
    def from_job_template_dto(dto: JobTemplateDTO) -> JobTemplate:
        if dto.job_type() == JobType.SHELL:
            shell_dto = DTOConverters._to_shell_job_template_dto(dto)
            return (
                ShellJobTemplate.builder()
                .with_name(shell_dto.name())
                .with_comment(shell_dto.comment())
                .with_executable(shell_dto.executable())
                .with_arguments(shell_dto.arguments())
                .with_environments(shell_dto.environments())
                .with_custom_fields(shell_dto.custom_fields())
                .with_scripts(shell_dto.scripts())
                .build()
            )

        if dto.job_type() == JobType.SPARK:
            spark_dto = DTOConverters._to_spark_job_template_dto(dto)
            return (
                SparkJobTemplate.builder()
                .with_name(spark_dto.name())
                .with_comment(spark_dto.comment())
                .with_executable(spark_dto.executable())
                .with_arguments(spark_dto.arguments())
                .with_environments(spark_dto.environments())
                .with_custom_fields(spark_dto.custom_fields())
                .with_class_name(spark_dto.class_name())
                .with_jars(spark_dto.jars())
                .with_files(spark_dto.files())
                .with_archives(spark_dto.archives())
                .with_configs(spark_dto.configs())
                .build()
            )

        raise ValueError(f"Unsupported job type: {dto.job_type()}")

    @staticmethod
    def to_job_template_dto(template: JobTemplate) -> JobTemplateDTO:
        if isinstance(template, ShellJobTemplate):
            shell_template = DTOConverters.to_shell_job_template(template)
            return ShellJobTemplateDTO(
                _job_type=shell_template.job_type(),
                _name=shell_template.name,
                _comment=shell_template.comment,
                _executable=shell_template.executable,
                _arguments=shell_template.arguments,
                _environments=shell_template.environments,
                _custom_fields=shell_template.custom_fields,
                _scripts=shell_template.scripts,
            )

        if isinstance(template, SparkJobTemplate):
            spark_template = DTOConverters.to_spark_job_template(template)
            return SparkJobTemplateDTO(
                _job_type=spark_template.job_type(),
                _name=spark_template.name,
                _comment=spark_template.comment,
                _executable=spark_template.executable,
                _arguments=spark_template.arguments,
                _environments=spark_template.environments,
                _custom_fields=spark_template.custom_fields,
                _class_name=spark_template.class_name,
                _jars=spark_template.jars,
                _files=spark_template.files,
                _archives=spark_template.archives,
                _configs=spark_template.configs,
            )

        raise ValueError(f"Unsupported job type: {type(template)}")

    @staticmethod
    def to_template_update_dto(template_update: TemplateUpdate) -> TemplateUpdateDTO:
        if isinstance(template_update, ShellTemplateUpdate):
            return ShellTemplateUpdateDTO(
                new_executable=template_update.get_new_executable(),
                new_arguments=template_update.get_new_arguments(),
                new_environments=template_update.get_new_environments(),
                new_custom_fields=template_update.get_new_custom_fields(),
                new_scripts=template_update.get_new_scripts(),
            )

        if isinstance(template_update, SparkTemplateUpdate):
            return SparkTemplateUpdateDTO(
                new_executable=template_update.get_new_executable(),
                new_arguments=template_update.get_new_arguments(),
                new_environments=template_update.get_new_environments(),
                new_custom_fields=template_update.get_new_custom_fields(),
                new_class_name=template_update.get_new_class_name(),
                new_jars=template_update.get_new_jars(),
                new_files=template_update.get_new_files(),
                new_archives=template_update.get_new_archives(),
                new_configs=template_update.get_new_configs(),
            )

        raise ValueError(f"Unsupported template update type: {type(template_update)}")

    @staticmethod
    def to_job_template_update_request(
        change: JobTemplateChange,
    ) -> JobTemplateUpdateRequest:
        if isinstance(change, RenameJobTemplate):
            return RenameJobTemplateRequest(change.get_new_name())

        if isinstance(change, UpdateJobTemplateComment):
            return UpdateJobTemplateCommentRequest(change.get_new_comment())

        if isinstance(change, UpdateJobTemplate):
            template_update_dto = DTOConverters.to_template_update_dto(
                change.get_template_update()
            )
            return UpdateJobTemplateContentRequest(template_update_dto)

        raise ValueError(f"Unknown change type: {type(change).__name__}")

    @staticmethod
    def to_tag_update_request(
        change: TagChange,
    ) -> TagUpdateRequestBase:
        """
        Converts a TagChange to a TagUpdateRequestBase.

        Args:
            change (TagChange): the TagChange to convert.

        Raises:
            IllegalArgumentException: if the change is not a valid TagChange.

        Returns:
            TagUpdateRequestBase: the TagUpdateRequestBase corresponding to the change.
        """
        if isinstance(change, TagChange.AddAllowedValues):
            return TagUpdateRequest.AddAllowedValuesRequest(list(change.values))

        if isinstance(change, TagChange.RenameTag):
            return TagUpdateRequest.RenameTagRequest(change.new_name)

        if isinstance(change, TagChange.UpdateTagComment):
            return TagUpdateRequest.UpdateTagCommentRequest(change.new_comment)

        if isinstance(change, TagChange.SetProperty):
            return TagUpdateRequest.SetTagPropertyRequest(
                change.name,
                change.value,
            )
        if isinstance(change, TagChange.RemoveProperty):
            return TagUpdateRequest.RemoveTagPropertyRequest(change.removed_property)

        raise IllegalArgumentException(f"Unknown change type: {type(change)}")

    @staticmethod
    def to_policy_update_request(
        change: PolicyChange,
    ) -> PolicyUpdateRequestBase:
        """
        Converts a PolicyChange to a PolicyUpdateRequestBase.

        Args:
            change (PolicyChange): the PolicyChange to convert.

        Raises:
            IllegalArgumentException: if the change is not a valid PolicyChange.

        Returns:
            PolicyUpdateRequestBase: the PolicyUpdateRequestBase corresponding
                to the change.
        """
        if isinstance(change, PolicyChange.RenamePolicy):
            return PolicyUpdateRequest.RenamePolicyRequest(change.new_name)

        if isinstance(change, PolicyChange.UpdatePolicyComment):
            return PolicyUpdateRequest.UpdatePolicyCommentRequest(change.new_comment)

        if isinstance(change, PolicyChange.UpdateContent):
            return PolicyUpdateRequest.UpdatePolicyContentRequest(
                change.policy_type,
                DTOConverters.to_policy_content_dto(change.content),
            )

        raise IllegalArgumentException(f"Unknown change type: {type(change)}")

    @staticmethod
    def to_policy_content_dto(content: PolicyContent) -> PolicyContentDTO:
        """
        Converts a domain PolicyContent to its PolicyContentDTO form.

        Args:
            content (PolicyContent): the policy content to convert.

        Raises:
            IllegalArgumentException: if the content type is not supported.

        Returns:
            PolicyContentDTO: the DTO corresponding to the content.
        """
        if isinstance(content, PolicyContents.CustomContent):
            return CustomContentDTO(
                _custom_rules=content.rules(),
                _properties=content.properties(),
                _supported_object_types=content.supported_object_types(),
            )

        if isinstance(content, IcebergDataCompactionContent):
            spec = content.execution_spec()
            return IcebergCompactionContentDTO(
                _target_file_size_bytes=content.target_file_size_bytes(),
                _tolerance=content.tolerance(),
                _min_delete_file_number=content.min_delete_file_number(),
                _data_file_mse_weight=content.data_file_mse_weight(),
                _delete_file_number_weight=content.delete_file_number_weight(),
                _max_partition_num=content.max_partition_num(),
                _rewrite_strategy=content.rewrite_strategy(),
                _sort_order=content.sort_order(),
                _rewrite_options=content.rewrite_options(),
                _time_trigger=spec.time_trigger(),
                _time_zone=spec.time_zone(),
                _commit_trigger=spec.commit_trigger(),
                _min_interval_ms=spec.min_interval_ms(),
                _job_options=spec.job_options(),
                _updater_options=spec.updater_options(),
            )

        if isinstance(content, IcebergOrphanFileRemovalContent):
            spec = content.execution_spec()
            return IcebergOrphanFileRemovalContentDTO(
                _older_than_days=content.older_than_days(),
                _location=content.location(),
                _dry_run=content.dry_run(),
                _prefix_listing=content.prefix_listing(),
                _time_trigger=spec.time_trigger(),
                _time_zone=spec.time_zone(),
                _commit_trigger=spec.commit_trigger(),
                _min_interval_ms=spec.min_interval_ms(),
                _job_options=spec.job_options(),
                _updater_options=spec.updater_options(),
            )

        if isinstance(content, IcebergRewriteManifestsContent):
            spec = content.execution_spec()
            return IcebergRewriteManifestsContentDTO(
                _manifest_count_threshold=content.manifest_count_threshold(),
                _spec_id=content.spec_id(),
                _use_caching=content.use_caching(),
                _time_trigger=spec.time_trigger(),
                _time_zone=spec.time_zone(),
                _commit_trigger=spec.commit_trigger(),
                _min_interval_ms=spec.min_interval_ms(),
                _job_options=spec.job_options(),
                _updater_options=spec.updater_options(),
            )

        if isinstance(content, IcebergSnapshotExpirationContent):
            spec = content.execution_spec()
            return IcebergSnapshotExpirationContentDTO(
                _older_than_days=content.older_than_days(),
                _retain_last=content.retain_last(),
                _stream_results=content.stream_results(),
                _time_trigger=spec.time_trigger(),
                _time_zone=spec.time_zone(),
                _commit_trigger=spec.commit_trigger(),
                _min_interval_ms=spec.min_interval_ms(),
                _job_options=spec.job_options(),
                _updater_options=spec.updater_options(),
            )

        if isinstance(content, RowFilterContent):
            return RowFilterContentDTO(_expression=content.expression())

        if isinstance(content, ColumnMaskContent):
            return ColumnMaskContentDTO(_expression=content.expression())

        if isinstance(content, AccessControlContent):
            return AccessControlContentDTO(
                _privileges=content.privileges(),
                _applicable_roles=content.applicable_roles(),
            )

        raise IllegalArgumentException(f"Unknown policy content type: {type(content)}")

    @staticmethod
    def from_policy_content_dto(dto: PolicyContentDTO) -> PolicyContent:
        """
        Converts a PolicyContentDTO to its domain PolicyContent form.

        Args:
            dto (PolicyContentDTO): the policy content DTO to convert.

        Returns:
            PolicyContent: the domain content corresponding to the DTO.
        """
        return dto.to_domain_content()

    @staticmethod
    def to_privilege_dto(privilege: Privilege) -> PrivilegeDTO:
        return PrivilegeDTO(privilege.name(), privilege.condition())

    @staticmethod
    def to_securable_object_dto(obj: SecurableObject) -> SecurableObjectDTO:
        privilege_dtos = [DTOConverters.to_privilege_dto(p) for p in obj.privileges()]
        return SecurableObjectDTO(obj.full_name(), obj.type(), privilege_dtos)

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

from abc import ABC, abstractmethod

from gravitino.api.policy.policy import Policy
from gravitino.api.policy.policy_change import PolicyChange
from gravitino.api.policy.policy_content import PolicyContent
from gravitino.api.policy.policy_tag_association import PolicyTagAssociation
from gravitino.exceptions.base import UnsupportedOperationException


class PolicyOperations(ABC):
    """The operations for interacting with policies in a metalake: listing,
    creating, altering, enabling, disabling and deleting policies."""

    @abstractmethod
    def list_policies(self) -> list[str]:
        """Lists the names of all policies in the metalake.

        Returns:
            list[str]: The names of the policies.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        raise NotImplementedError()

    @abstractmethod
    def list_policy_infos(self) -> list[Policy]:
        """Lists all policies in the metalake with their details.

        Returns:
            list[Policy]: The policies.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        raise NotImplementedError()

    @abstractmethod
    def get_policy(self, policy_name: str) -> Policy:
        """Gets a policy by name.

        Args:
            policy_name: The name of the policy.

        Returns:
            Policy: The policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
        """
        raise NotImplementedError()

    @abstractmethod
    def create_policy(
        self,
        policy_name: str,
        policy_type: str,
        comment: str | None,
        enabled: bool,
        content: PolicyContent,
    ) -> Policy:
        """Creates a policy in the metalake.

        Args:
            policy_name: The name of the policy.
            policy_type: The type of the policy.
            comment: The comment of the policy.
            enabled: Whether the policy is enabled.
            content: The content of the policy.

        Returns:
            Policy: The created policy.

        Raises:
            PolicyAlreadyExistsException: If a policy with the same name
                already exists.
        """
        raise NotImplementedError()

    @abstractmethod
    def enable_policy(self, policy_name: str) -> None:
        """Enables a policy.

        Args:
            policy_name: The name of the policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
        """
        raise NotImplementedError()

    @abstractmethod
    def disable_policy(self, policy_name: str) -> None:
        """Disables a policy.

        Args:
            policy_name: The name of the policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
        """
        raise NotImplementedError()

    @abstractmethod
    def alter_policy(self, policy_name: str, *changes: PolicyChange) -> Policy:
        """Alters a policy in the metalake.

        Args:
            policy_name: The name of the policy.
            changes: The changes to apply to the policy.

        Returns:
            Policy: The altered policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
            PolicyAlreadyExistsException: If a rename targets an existing
                policy name.
        """
        raise NotImplementedError()

    @abstractmethod
    def delete_policy(self, policy_name: str, force: bool = False) -> bool:
        """Deletes a policy from the metalake.

        Args:
            policy_name: The name of the policy.
            force (bool): Remove existing associations if authorized.

        Returns:
            bool: True if the policy was deleted, False if it did not exist.

        Raises:
            InUseException: If the policy has tag associations and force is False.
            NoSuchPolicyException: If the policy does not exist.
        """
        raise NotImplementedError()

    def list_tag_associations_for_policy(
        self, policy_name: str
    ) -> list[PolicyTagAssociation]:
        """Lists the tag associations of a policy.

        Args:
            policy_name: The name of the policy.

        Returns:
            list[PolicyTagAssociation]: The tag associations of the policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
            UnsupportedOperationException: If the implementation does not
                support listing tag associations.
        """
        raise UnsupportedOperationException(
            "listTagAssociationsForPolicy is not supported"
        )

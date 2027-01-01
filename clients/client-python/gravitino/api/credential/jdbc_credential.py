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

from abc import ABC
from typing import Dict

from gravitino.api.credential.credential import Credential
from gravitino.utils.precondition import Precondition


class JdbcCredential(Credential, ABC):
    """Represents JDBC credential for accessing JDBC backend services."""

    JDBC_CREDENTIAL_TYPE: str = "jdbc-user-password"
    _JDBC_USER: str = "jdbc-user"
    _JDBC_PASSWORD: str = "jdbc-password"

    def __init__(self, credential_info: Dict[str, str], expire_time_in_ms: int):
        self._jdbc_user = credential_info.get(self._JDBC_USER, None)
        self._jdbc_password = credential_info.get(self._JDBC_PASSWORD, None)
        Precondition.check_string_not_empty(
            self._jdbc_user, "JDBC user should not be empty"
        )
        Precondition.check_argument(
            self._jdbc_password is not None, "JDBC password should not be null"
        )
        Precondition.check_argument(
            expire_time_in_ms == 0,
            "The expiration time of JdbcCredential should be 0",
        )

    def credential_type(self) -> str:
        """Returns the type of the credential.

        Returns:
            The type of the credential.
        """
        return self.JDBC_CREDENTIAL_TYPE

    def expire_time_in_ms(self) -> int:
        """Returns the expiration time of the credential in milliseconds since
        the epoch, 0 means it will never expire.

        Returns:
            The expiration time of the credential.
        """
        return 0

    def credential_info(self) -> Dict[str, str]:
        """Returns the credential information.

        Returns:
            The credential information.
        """
        return {
            self._JDBC_USER: self._jdbc_user,
            self._JDBC_PASSWORD: self._jdbc_password,
        }

    def jdbc_user(self) -> str:
        """Returns the JDBC user name.

        Returns:
            The JDBC user name.
        """
        return self._jdbc_user

    def jdbc_password(self) -> str:
        """Returns the JDBC password.

        Returns:
            The JDBC password.
        """
        return self._jdbc_password

    def __repr__(self) -> str:
        return f"JdbcCredential(jdbc_user={self._jdbc_user!r})"

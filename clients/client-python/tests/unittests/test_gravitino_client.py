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
from unittest.mock import Mock, patch

from gravitino import GravitinoAdminClient, GravitinoClient
from gravitino.client.gravitino_client_config import GravitinoClientConfig
from gravitino.constants.timeout import TIMEOUT
from tests.unittests import mock_base


class TestClientConstruction(unittest.TestCase):
    def test_invalid_pool_size_releases_provider_before_authentication(self):
        provider = Mock()
        with self.assertRaisesRegex(ValueError, "pool_size"):
            GravitinoAdminClient(
                "http://localhost",
                auth_data_provider=provider,
                client_config={"gravitino_client_connection_pool_size": False},
            )
        provider.get_token_data.assert_not_called()
        provider.close.assert_called_once_with()

    def test_initialization_error_survives_cleanup_failure(self):
        for method in ("check_version", "check_metalake_name", "load_metalake"):
            with (
                self.subTest(method=method),
                patch(
                    "gravitino.client.gravitino_client_base.GravitinoClientBase."
                    + method,
                    side_effect=ValueError("initialization failed"),
                ),
            ):
                provider = Mock()
                provider.close.side_effect = RuntimeError("cleanup failed")
                with self.assertRaisesRegex(ValueError, "initialization failed"):
                    GravitinoClient(
                        "http://localhost",
                        "test",
                        check_version=method == "check_version",
                        auth_data_provider=provider,
                    )
                provider.close.assert_called_once_with()


@mock_base.mock_data
class TestMetalake(unittest.TestCase):
    # pylint: disable=W0212
    def test_gravitino_client_close_delegates_without_request(self, *mock_methods):
        auth_data_provider = Mock()
        gravitino_client = GravitinoClient(
            uri="http://localhost:8090",
            metalake_name="test",
            check_version=False,
            auth_data_provider=auth_data_provider,
        )

        with patch("gravitino.utils.http_client.build_opener") as build_opener:
            gravitino_client.close()
            gravitino_client.close()

        auth_data_provider.close.assert_called_once_with()
        build_opener.assert_not_called()

    def test_gravitino_client_headers(self, *mock_methods):
        expected_headers = {
            "k1": "v1",
        }
        gravitino_admin_client = GravitinoAdminClient(
            uri="http://localhost:8090",
            request_headers=expected_headers,
        )
        self.assertEqual(
            expected_headers["k1"],
            gravitino_admin_client._rest_client.request_headers["k1"],
        )

        gravitino_client = GravitinoClient(
            uri="http://localhost:8090",
            metalake_name="test",
            request_headers=expected_headers,
        )
        self.assertEqual(
            expected_headers["k1"], gravitino_client._rest_client.request_headers["k1"]
        )

    def test_gravitino_client_timeout(self, *mock_methods):
        gravitino_admin_client = GravitinoAdminClient(
            uri="http://localhost:8090",
        )
        self.assertEqual(TIMEOUT, gravitino_admin_client._rest_client.timeout)

        gravitino_admin_client = GravitinoAdminClient(
            uri="http://localhost:8090",
            client_config={"gravitino_client_request_timeout": 60},
        )
        self.assertEqual(60, gravitino_admin_client._rest_client.timeout)

        gravitino_client = GravitinoClient(
            uri="http://localhost:8090",
            metalake_name="test",
            client_config={"gravitino_client_request_timeout": 60},
        )
        self.assertEqual(60, gravitino_client._rest_client.timeout)

    def test_invalid_gravitino_client_config(self, *mock_methods):
        # test invalid config
        self.assertRaisesRegex(
            ValueError,
            "Invalid property for client: gravitino_client_request_timeout_xxxxxx",
            GravitinoClientConfig.build_from_properties,
            {"gravitino_client_request_timeout_xxxxxx": 1},
        )

        client_config = GravitinoClientConfig.build_from_properties(
            {"gravitino_client_request_timeout": -1}
        )
        self.assertRaisesRegex(
            ValueError,
            "Value '-1' for key 'gravitino_client_request_timeout' is invalid. The value must be a positive number",
            client_config.get_client_request_timeout,
        )

        client_config = GravitinoClientConfig.build_from_properties(
            {"gravitino_client_request_timeout": "a"}
        )
        self.assertRaisesRegex(
            ValueError,
            "Value 'a' for key 'gravitino_client_request_timeout' must be an integer",
            client_config.get_client_request_timeout,
        )

    def test_retry_config_is_validated_before_io(self, *mock_methods):
        attempts = "gravitino_client_max_attempts"
        budget = "gravitino_client_retry_timeout"
        invalid = [
            {attempts: value} for value in (0, -1, True, False, 1.5, "2.5", None)
        ] + [{budget: value} for value in (0, -1, True, "nan", "inf", "invalid", None)]
        invalid.append({attempts: 2, "gravitino_client_request_timeout": 0})
        with patch("gravitino.utils.http_client.build_opener") as opener:
            for config in invalid:
                with self.subTest(config=config), self.assertRaises(ValueError):
                    GravitinoAdminClient("http://localhost", client_config=config)
            opener.assert_not_called()

    def test_retry_settings_preserve_legacy_zero_timeout(self, *mock_methods):
        client = GravitinoClient(
            uri="http://localhost",
            metalake_name="test",
            client_config={
                "gravitino_client_request_timeout": 0,
                "gravitino_client_retry_timeout": 5,
            },
        )
        with patch("gravitino.utils.http_client.build_opener") as opener:
            opener.return_value.open.side_effect = TimeoutError
            with self.assertRaises(TimeoutError):
                client.get_server_version()
            opener.return_value.open.assert_called_once()
            self.assertEqual(0, opener.return_value.open.call_args.kwargs["timeout"])

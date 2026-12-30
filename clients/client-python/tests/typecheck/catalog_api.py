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

"""Check the public Catalog API with Pyright from clients/client-python.

With the locked core dependencies installed, run:
    pyright --pythonpath .venv/bin/python tests/typecheck/catalog_api.py
"""

from typing_extensions import assert_type

from gravitino import Catalog, GravitinoClient
from gravitino.api.catalog_change import CatalogChange


def check_catalog_api(client: GravitinoClient, change: CatalogChange) -> None:
    """Verify the types visible to callers without connecting to a server."""
    assert_type(client.list_catalogs(), list[str])
    assert_type(client.list_catalogs_info(include_properties=False), list[Catalog])
    assert_type(client.load_catalog("sales"), Catalog)
    assert_type(
        client.create_catalog("files", Catalog.Type.FILESET, None, "", {}), Catalog
    )
    assert_type(client.alter_catalog("sales", change), Catalog)

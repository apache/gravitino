# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Run against a locally built distribution with python3 test_packaged_delta.py PACKAGE."""

import contextlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
import uuid


def request(base, method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = Request(base + path, method=method, data=data,
                  headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=10) as response:
        payload = json.load(response)
    assert payload["code"] == 0, payload
    return payload


@contextlib.contextmanager
def server(home, base):
    env = dict(os.environ, GRAVITINO_HOME=str(home), GRAVITINO_CONF_DIR=str(home / "conf"))
    process = subprocess.Popen([home / "bin/gravitino.sh", "run"], cwd=home, env=env)
    try:
        for _ in range(90):
            if process.poll() is not None:
                raise RuntimeError(f"Server exited with {process.returncode}")
            try:
                request(base, "GET", "/metalakes")
                break
            except URLError:
                time.sleep(1)
        else:
            raise TimeoutError("Server did not start")
        yield
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def write_commit(log, version, table_id, names):
    fields = [{"name": n, "type": "long", "nullable": True, "metadata": {}} for n in names]
    metadata = {"id": table_id, "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps({"type": "struct", "fields": fields}),
                "partitionColumns": [], "configuration": {}, "createdTime": 0}
    actions = [{"metaData": metadata}]
    if version == 0:
        actions.insert(0, {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
    (log / f"{version:020d}.json").write_text("".join(json.dumps(a) + "\n" for a in actions))


def run(package, home):
    # Private configuration and H2 store; only immutable distribution artifacts are shared.
    for name in ("bin", "libs", "catalogs", "scripts", "plugins", "aux-service", "web", "web-v2"):
        if (package / name).exists():
            (home / name).symlink_to(package / name)
    shutil.copytree(package / "conf", home / "conf")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with (home / "conf/gravitino.conf").open("a") as conf:
        conf.write(f"\ngravitino.server.webserver.httpPort={port}\n"
                   "gravitino.server.webserver.host=127.0.0.1\ngravitino.auxService.names=\n")
    base = f"http://127.0.0.1:{port}/api"
    log = home / "orders/_delta_log"
    log.mkdir(parents=True)
    table_id = str(uuid.uuid4())
    write_commit(log, 0, table_id, ["id"])
    catalogs = "/metalakes/test/catalogs"
    schemas = catalogs + "/delta_prod/schemas"
    tables = schemas + "/sales/tables"
    table = tables + "/orders"
    registration = {"name": "orders", "columns": [], "properties": {
        "external": "true", "location": log.parent.as_uri()}}
    warehouse = os.environ.get("DELTA_TEST_WAREHOUSE", (home / "warehouse").as_uri())
    managed = {"name": "events", "properties": {"external": "false"},
               "columns": [{"name": "id", "type": "long", "nullable": True},
                           {"name": "region", "type": "string", "nullable": True}],
               "partitioning": [{"strategy": "identity", "fieldName": ["region"]}]}
    with server(home, base):
        request(base, "POST", "/metalakes", {"name": "test"})
        request(base, "POST", catalogs, {"name": "delta_prod", "type": "RELATIONAL",
                                         "provider": "lakehouse-delta", "properties": {"warehouse": warehouse}})
        request(base, "POST", schemas, {"name": "sales"})
        invalid = dict(registration, name="missing", properties={
            "external": "true", "location": (home / "missing").as_uri()})
        try:
            request(base, "POST", tables, invalid)
        except HTTPError as exc:
            assert exc.code == 400
        else:
            raise AssertionError("Registered a path without a Delta log")
        created = request(base, "POST", tables, registration)["table"]
        assert [c["name"] for c in created["columns"]] == ["id"]
        physical = request(base, "POST", tables, managed)["table"]
        location = physical["properties"]["location"]
        assert location.endswith("/sales/events"), location
        assert physical["partitioning"] == managed["partitioning"]
        try:
            request(base, "POST", tables, managed)
        except HTTPError as exc:
            assert exc.code == 409, exc.read()
        else:
            raise AssertionError("Created a duplicate managed table")
    write_commit(log, 1, table_id, ["id", "amount"])
    with server(home, base):
        reopened = request(base, "GET", tables + "/events")["table"]
        assert reopened["properties"]["location"] == location
        assert [c["name"] for c in reopened["columns"]] == ["id", "region"]
        for target in (tables + "/events", schemas + "/sales?cascade=true"):
            try:
                request(base, "DELETE", target)
            except HTTPError as exc:
                assert b"managed Delta table" in exc.read()
            else:
                raise AssertionError(f"Removed managed registration through {target}")
        if os.environ.get("DELTA_TEST_SPARK") == "1":
            from pyspark.sql import SparkSession
            spark = SparkSession.builder.appName("gravitino-managed-delta").getOrCreate()
            try:
                assert spark.read.format("delta").load(location).count() == 0
                spark.createDataFrame([(1, "west")], "id long, region string").write.format(
                    "delta").mode("append").save(location)
                assert [tuple(r) for r in spark.read.format("delta").load(location).collect()] == [(1, "west")]
                assert request(base, "GET", tables + "/events")["table"]["properties"]["location"] == location
            finally:
                spark.stop()
        loaded = request(base, "GET", table)["table"]
        assert [c["name"] for c in loaded["columns"]] == ["id", "amount"]
        assert loaded["properties"]["format"] == "delta"
        # Replace the entire log under the same location with a different physical table.
        log.rename(log.with_name("old_log"))
        log.mkdir()
        write_commit(log, 0, str(uuid.uuid4()), ["other"])
        try:
            request(base, "GET", table)
        except HTTPError as exc:
            assert b"identity changed" in exc.read()
        else:
            raise AssertionError("Loaded a different physical table under the original registration")
        request(base, "DELETE", table)
        assert any(log.iterdir()), "Unregister removed the Delta log"


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp_dir:
        run(Path(sys.argv[1]).resolve(), Path(temp_dir))

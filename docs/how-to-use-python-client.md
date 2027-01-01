---
title: "Python Client"
slug: "/how-to-use-gravitino-python-client"
date: 2024-05-09
keyword: "Gravitino Python client"
license: "This software is licensed under the Apache License version 2."
---
## Introduction

Apache Gravitino is a high-performance, geo-distributed, and federated metadata lake.
It manages the metadata directly in different sources, types, and regions, also provides users
the unified metadata access for data and AI assets.

Gravitino Python client helps data scientists easily manage metadata using Python language.

![gravitino-python-client-introduction](./assets/gravitino-python-client-introduction.png)

## Usage

Use Gravitino Python client library with Spark, PyTorch, Tensorflow, Ray and Python environment.

First of all, You must have a Gravitino server set up and run, You can refer document of
[How to install Gravitino](./how-to-install.md) to build Gravitino server from source code and
install it in your local.

### Python Client API

```shell
pip install apache-gravitino
```

The base installation provides the Gravitino metadata client. To reuse HTTP connections
across metadata calls, install the optional transport and set
[`gravitino_client_connection_pool_size`](./how-to-use-gravitino-client.md#reuse-python-http-connections)
when creating the client.

```shell
pip install "apache-gravitino[http]"
```

For GVFS with local `file://` paths
and no remote backend, install only the shared GVFS dependencies:

```shell
pip install "apache-gravitino[gvfs]"
```

For a remote storage backend, install its extra, for example:

```shell
pip install "apache-gravitino[hdfs]"
pip install "apache-gravitino[s3]"
pip install "apache-gravitino[gcs]"
pip install "apache-gravitino[oss]"
pip install "apache-gravitino[azure]"
```

To preserve the previous installation profile that included all GVFS backends, install
`apache-gravitino[storage]`. Ray Data applications that only use Gravitino for metadata can install
the base Gravitino client alongside their Ray Data dependencies without installing these storage
extras.

1. [Manage metalake using Gravitino Python API](./manage-metalake-using-gravitino.md?language=python)
2. [Manage fileset metadata using Gravitino Python API](./manage-fileset-metadata-using-gravitino.md?language=python)
3. [Manage Semantic Model metadata using Gravitino Python API](./manage-semantic-model-metadata-using-gravitino.md?language=python)
4. [Manage view metadata using Gravitino Python API](./manage-view-metadata-using-gravitino.md?language=python)

### View Operations

Use `as_view_catalog()` on a loaded relational catalog to manage views. The
[View guide](./manage-view-metadata-using-gravitino.md?language=python) includes Python examples for view
creation, list/load, alteration (rename, set/remove property, and replace), and drop operations.

### HTTP Error Handling

Valid Gravitino and OAuth2 error responses retain their existing domain exceptions.
When an HTTP error has an empty, unreadable or invalid error response, the client raises
`gravitino.exceptions.base.HTTPResponseException`, a subclass of `RESTException`.
Its `status_code`, `request_method` and `endpoint` attributes describe the HTTP status,
the original client request method and its origin (scheme, hostname and optional port).
Applications can catch `RESTException` to include these fallback failures.

Fallback diagnostics omit URL credentials, paths, query parameters, fragments, request data,
response headers and response bodies. The default traceback suppresses the underlying
HTTP and decoding exception chain. Existing domain error messages are unchanged.
This replaces the decoding or validation exceptions previously exposed for invalid HTTP
error responses, and bypasses custom error handlers for empty or invalid error responses.

By default, the client makes one attempt. With [retries enabled](./how-to-use-gravitino-client.md#python-client-configuration)
on the default `urllib` transport,
only `get_server_version`, `load_metalake`, `list_catalogs` and `load_catalog` can retry.
Each read has its own budget, including the version check and metalake lookup during
client construction. Writes, token requests, job polling and Fileset location requests
remain single-attempt. Pooled requests also use a single attempt, even when retries
are enabled. Applications still handle optimistic lock conflicts.

The client retries connection refusals, connection resets and network timeouts during
these reads. When using a proxy, the client does not retry connection failures or
timeouts that occur before it receives the response headers. A timeout while reading
the body of a successful response can still trigger a retry.

The client also retries HTTP 503 with Gravitino code 1013, and HTTP 429, 502, 503
or 504 without a usable error response. Other domain errors stop retries, including
catalog connection failures (HTTP 502 with code 1007). Authentication failures also
stop retries. When attempts run out, the last failure retains its usual exception type.

The budget includes authentication, requests, response reads and backoff. The client
uses exponential backoff with jitter and honors a longer `Retry-After` delay given in
seconds or as an HTTP date. If the delay would use up the remaining time, the client
returns the last error immediately. Each attempt's socket timeout is capped by the
remaining budget. No new attempt starts after expiry. An operation already in progress
can finish later, for example when a response arrives in small chunks. A late success
is returned normally. If the budget expires before the first request can be sent, the
client raises `TimeoutError`.

### Runtime dependency ranges

The metadata client and optional HTTP, storage or Lance integrations use these runtime
requirements. Development and standard integration-test dependencies are pinned separately.

| Installation            | Runtime requirements                                                      |
| ----------------------- | ------------------------------------------------------------------------- |
| Core                    | `dataclasses-json>=0.6.7,<0.7`, `simplejson>=3.20.1,<5`, `tzdata>=2024.1` |
| HTTP connection pooling | `urllib3>=2.8.1,<3`                                                       |
| GVFS shared             | `cachetools>=7.1.4,<8`, `fsspec>=2023.12.1`, `readerwriterlock>=1.0.9,<2` |
| HDFS                    | `pyarrow>=17.0.0,<27`                                                     |
| S3                      | `s3fs>=2023.12.1`                                                         |
| GCS                     | `gcsfs>=2023.12.1`                                                        |
| OSS                     | `ossfs>=2025.5.0`                                                         |
| Azure                   | `adlfs>=2026.2.0`                                                         |
| Lance                   | `ray>=2.55.1`, `lance-ray>=0.3.0,<1`                                      |

Backend libraries also constrain their dependencies. For example, s3fs and gcsfs
2023.12.1 both require fsspec 2023.12.1. The installer selects a compatible combination
when multiple extras or `[storage]` are requested. The storage profile does not include
`[lance]`; request both extras when both features are needed.

Python package compatibility also applies. For example, PyArrow 26 requires Python 3.11
or later. The allowed ranges do not imply that every version combination has been tested.

### Semantic Model Ossie Import and Export

Use `as_semantic_model_catalog()` on a loaded relational catalog to manage Semantic Models.
The [Semantic Model guide](./manage-semantic-model-metadata-using-gravitino.md?language=python)
includes Python examples for native creation, list/load, alteration, deletion, and Apache Ossie
YAML/JSON import and export, along with the source and permission requirements.

The SDK transfers Ossie document text directly and requires no YAML parser. Import and export
default to `document_format="yaml"`; use `"json"` for JSON documents.

### Fileset Example

We offer a playground environment to help you quickly understand how to use Gravitino Python
client to manage non-tabular data on HDFS via Fileset in Gravitino. You can refer to the
document [How to use the playground](./how-to-use-the-playground.md)
to launch a Gravitino server, HDFS and Jupyter notebook environment in you local Docker environment.

Waiting for the playground Docker environment to start, you can directly open
`http://localhost:18888/lab/tree/gravitino-fileset-example.ipynb` in the browser and run the example.

The [gravitino-fileset-example](https://github.com/apache/gravitino-playground/blob/main/init/jupyter/gravitino-fileset-example.ipynb)
contains the following code snippets:

1. Install HDFS Python client.
2. Create a HDFS client to connect HDFS and to do some test operations.
3. Install the Gravitino Python client with HDFS support: `pip install "apache-gravitino[hdfs]"`.
4. Initialize Gravitino admin client and create a Gravitino metalake.
5. Initialize Gravitino client and list metalakes.
6. Create a Gravitino `Catalog` and special `type` is `Catalog.Type.FILESET` and `provider` is
   [fileset](./fileset-catalog.md)
7. Create a Gravitino `Schema` with the `location` pointed to a HDFS path, and use `hdfs client` to
   check if the schema location is successfully created in HDFS.
8. Create a `Fileset` with `type` is [Fileset.Type.MANAGED](./manage-fileset-metadata-using-gravitino.md#fileset-operations),
   use `hdfs client` to check if the fileset location was successfully created in HDFS.
9. Drop this `Fileset.Type.MANAGED` type fileset and check if the fileset location was
   successfully deleted in HDFS.
10. Create a `Fileset` with `type` is [Fileset.Type.EXTERNAL](./manage-fileset-metadata-using-gravitino.md#fileset-operations)
    and `location` pointed to exist HDFS path
11. Drop this `Fileset.Type.EXTERNAL` type fileset and check if the fileset location was
    not deleted in HDFS.

## Python Client Development

Use any IDE to develop Gravitino Python Client. Directly open the client-python module project in the IDE.

### Prerequisites

+ Python 3.10+
+ Refer to [How to build Gravitino](./how-to-build.md#prerequisites) to have necessary build
  environment ready for building.

### Develop with uv

The Python client also provides an optional [uv](https://docs.astral.sh/uv/) development
workflow. The standard Gradle build, test, CI, and release commands use the existing
environment setup.

To opt in through Gradle, install uv on `PATH` and run these commands from the repository root:

```shell
./gradlew :clients:client-python:uvBuild
./gradlew :clients:client-python:uvTest
```

`uvBuild` runs Pylint and generates the Python client version file. `uvTest` includes
`uvBuild` and runs the unit suite. Gradle installs locked dependencies in
`clients/client-python/build/uv-dev-venv` and writes the HTML coverage report under
`clients/client-python/build/reports/uv-coverage`. Use `-PpythonVersion` to select
a supported Python version.

Install uv, then run the following commands from `clients/client-python`:

```shell
uv sync --locked --extra dev --python 3.12
uv run --locked --extra dev python scripts/generate_version.py
uv run --locked --extra dev black --check gravitino tests scripts
uv run --locked --extra dev pylint gravitino tests scripts
PYTHONPATH="$PWD" uv run --locked --extra dev --directory tests/unittests python -m unittest
```

The version-generation command is required after a fresh checkout. Configure your IDE to use
`clients/client-python/.venv/bin/python` (or `.venv/Scripts/python.exe` on Windows).
For another supported Python version, select it with `--python`. Use a separate environment
when switching between Python versions or dependency combinations.
The unit-test command sets `PYTHONPATH` to make the existing shared test helpers importable,
as the Gradle test task does.

`setup.py` and the existing `requirements*.txt` files continue to declare package metadata
and dependencies. `uv.lock` records the resolved development environment; SDK users can
continue installing the published package with pip. After changing a requirement file,
run `uv lock`, review the lockfile changes, and verify `uv lock --check`. Use
`uv sync --locked --all-extras` to install all existing optional extras in the
development environment.

For an independent lock, metadata-equivalence and cache-invalidation check, run:

```shell
uv run --locked python scripts/check_uv_workflow.py
```

This lightweight check needs only the core client and the default setuptools development
tool. It changes README and requirements only in temporary source copies, reuses the uv
cache, and exits nonzero on failure. The uv commands above do not run integration tests;
use the existing Gradle commands below with their server or storage prerequisites.

### Build and Test

1. Clone the Gravitino project.

    ```shell
    git clone git@github.com:apache/gravitino.git
    ```

2. Build the Gravitino Python client module

    ```shell
    # Default Python version is 3.12
    ./gradlew :clients:client-python:build
    # If you want to build Python client with specific Python version,
    # add `-PpythonVersion` with version number:
    ./gradlew :clients:client-python:build -PpythonVersion=3.11
    ```
 
3. Run unit tests

    ```shell
    ./gradlew :clients:client-python:test -PskipITs
    ```

4. Run integration tests

   Because Python client connects to Gravitino Server to run integration tests,
   So it runs `./gradlew compileDistribution -x test` command automatically to compile the
   Gravitino project in the `distribution` directory. When you run integration tests via Gradle
   command or IDE, Gravitino integration test framework (`integration_test_env.py`)
   will start and stop Gravitino server automatically.

    ```shell
    ./gradlew :clients:client-python:test
    ```

5. Distribute the Gravitino Python client module

    ```shell
    ./gradlew :clients:client-python:distribution
    ```

6. Deploy the Gravitino Python client to https://pypi.org/project/apache-gravitino/

    ```shell
    ./gradlew :clients:client-python:deploy
    ```
   
### IDE Specific Settings

#### JetBrains IntelliJ IDEA

We use Conda Environment to manage Python Environment, to configure Python
SDK, you need to:

1. Make sure you installed [Python Plugin](https://plugins.jetbrains.com/plugin/631-python).
2. Make sure you followed the step to build python module in [Build and Test](#build-and-test)
3. Make sure you are at the root directory of Gravitino Git repository. 
4. Find conda executable by executing this command

   ```shell
   find $(pwd)/.gradle/python/*/Miniforge3/bin/conda
   
   # example output
   /Users/YOUR_USER_NAME/gravitino/.gradle/python/MacOSX/Miniforge3/bin/conda
   ```

5. Find Python Interpreter with this command:

   ```shell
   find $(pwd)/.gradle/python/*/Miniforge3/envs/*/bin/python
   
   # example output
   /Users/YOUR_USER_NAME/gravitino/.gradle/python/MacOSX/Miniforge3/envs/python-3.12/bin/python
   ```

6. Follow steps in [Create a conda environment](https://www.jetbrains.com/help/idea/configuring-python-sdk.html#gdizlj_44), 
and at step 5, choose [Existing conda environment](https://www.jetbrains.com/help/idea/configuring-python-sdk.html#existing-conda-environment)

7. Fill in the output from step 4 into *Conda executable* field, step 5 into *Interpreter* field.
![Configure conda_env](./assets/configure-conda-env.png)
And you will see a new Python SDK is added, and it has several packages installed.
![Add Platform SDK](./assets/add-platform-sdk.png)

8. Set `clients/client-python` module sdk to the one we set in previous step.
![Configure python module sdk](./assets/configure-python-module-sdk.png)

9. Done! Now, open any python files and start developing Gravitino Python Client.

##### Running Integration Tests in IntelliJ IDEA

Since integration tests require Gravitino Java distribution, so you cannot run tests with IntelliJ
[Run tests button](https://www.jetbrains.com/help/idea/performing-tests.html),
Please execute this gradle task with [Gradle Plugin](https://plugins.jetbrains.com/docs/intellij/tools-intellij-platform-gradle-plugin.html)
or in command line to run integration tests.

```shell
./gradlew clients:client-python:integrationTest
```

Or, you would see errors like:

```shell
...
ERROR:tests.integration.integration_test_env:Gravitino Python client integration test must configure `GRAVITINO_HOME`

Process finished with exit code 0
```

## Resources

+ Official website https://gravitino.apache.org/
+ Project home on GitHub: https://github.com/apache/gravitino/
+ Playground with Docker: https://github.com/apache/gravitino-playground
+ User documentation: https://gravitino.apache.org/docs/
+ Slack Community: [https://the-asf.slack.com#gravitino](https://the-asf.slack.com/archives/C078RESTT19)

## Domains

See [Manage domains](./manage-domains-in-gravitino.md) for a complete executable example
covering creation, publication, tag membership, reverse lookup and cleanup.

## License

Gravitino is under the Apache License Version 2.0, See the [LICENSE](https://github.com/apache/gravitino/blob/main/LICENSE) for the details.

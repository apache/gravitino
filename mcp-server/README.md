<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Apache Gravitino MCP Server

The Apache Gravitino Model Context Protocol (MCP) server lets MCP clients discover and manage
metadata in Gravitino.

With Python 3.11 or later and uv installed, run the following command from the `mcp-server`
directory to start the server over stdio. Replace `test` with your metalake name.

```shell
uv run python -m mcp_server --metalake test --gravitino-uri http://127.0.0.1:8090
```

For client configuration, authentication, HTTP transport, and the list of tools, see the
[Gravitino MCP server guide](https://github.com/apache/gravitino/blob/main/docs/gravitino-mcp-server.md).

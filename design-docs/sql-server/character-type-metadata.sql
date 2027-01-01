/*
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
*/

-- Run with sqlcmd -b on SQL Server 2019 or later.
SET NOCOUNT ON;
SET XACT_ABORT ON;

CREATE TABLE #character_metadata (
    narrow_fixed CHAR(10) COLLATE Latin1_General_100_CI_AS_SC NULL,
    national_fixed NCHAR(10) COLLATE Latin1_General_100_CI_AS_SC NULL,
    narrow_bounded VARCHAR(100) COLLATE Latin1_General_100_CI_AS_SC NULL,
    national_bounded NVARCHAR(100) COLLATE Latin1_General_100_CI_AS_SC NULL,
    narrow_max VARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
    national_max NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
    utf8_value VARCHAR(4) COLLATE Latin1_General_100_BIN2_UTF8 NULL,
    utf16_value NVARCHAR(2) COLLATE Latin1_General_100_CI_AS_SC NULL
);

DECLARE @expected TABLE (
    column_name sysname,
    type_name sysname,
    max_length smallint,
    collation_name sysname
);
INSERT @expected VALUES
    (N'narrow_fixed', N'char', 10, N'Latin1_General_100_CI_AS_SC'),
    (N'national_fixed', N'nchar', 20, N'Latin1_General_100_CI_AS_SC'),
    (N'narrow_bounded', N'varchar', 100, N'Latin1_General_100_CI_AS_SC'),
    (N'national_bounded', N'nvarchar', 200, N'Latin1_General_100_CI_AS_SC'),
    (N'narrow_max', N'varchar', -1, N'Latin1_General_100_CI_AS_SC'),
    (N'national_max', N'nvarchar', -1, N'Latin1_General_100_CI_AS_SC'),
    (N'utf8_value', N'varchar', 4, N'Latin1_General_100_BIN2_UTF8'),
    (N'utf16_value', N'nvarchar', 4, N'Latin1_General_100_CI_AS_SC');

DECLARE @table_id int = OBJECT_ID(N'tempdb..#character_metadata');
IF EXISTS (
    SELECT column_name, type_name, max_length, collation_name FROM @expected
    EXCEPT
    SELECT c.name COLLATE DATABASE_DEFAULT,
        t.name COLLATE DATABASE_DEFAULT,
        c.max_length,
        c.collation_name COLLATE DATABASE_DEFAULT
    FROM tempdb.sys.columns AS c
    JOIN tempdb.sys.types AS t ON c.user_type_id = t.user_type_id
    WHERE c.object_id = @table_id
)
    THROW 50000, 'SQL Server character column metadata differs from the expected declarations.', 1;

IF ISNULL(CONVERT(int, COLLATIONPROPERTY(N'Latin1_General_100_BIN2_UTF8', 'CodePage')), -1) <> 65001
    OR ISNULL(CONVERT(int, COLLATIONPROPERTY(N'Latin1_General_100_CI_AS_SC', 'CodePage')), -1) <> 1252
    THROW 50001, 'The test collations use unexpected code pages.', 1;

-- U+1F600 encoded as the little-endian UTF-16 surrogate pair D83D DE00.
DECLARE @supplementary nvarchar(2) = CONVERT(nvarchar(2), 0x3DD800DE);
INSERT #character_metadata (utf8_value, utf16_value) VALUES (@supplementary, @supplementary);
IF NOT EXISTS (
    SELECT 1
    FROM #character_metadata
    WHERE CONVERT(varbinary(4), utf8_value) = 0xF09F9880
        AND CONVERT(varbinary(4), utf16_value) = 0x3DD800DE
)
    THROW 50002, 'A supplementary character did not round-trip in both encodings.', 1;

ALTER TABLE #character_metadata ALTER COLUMN national_bounded
    NVARCHAR(200) COLLATE Latin1_General_100_CI_AS_SC NULL;
IF NOT EXISTS (
    SELECT 1
    FROM tempdb.sys.columns AS c
    JOIN tempdb.sys.types AS t ON c.user_type_id = t.user_type_id
    WHERE c.object_id = @table_id
        AND c.name = N'national_bounded'
        AND t.name = N'nvarchar'
        AND c.max_length = 400
        AND c.collation_name = N'Latin1_General_100_CI_AS_SC'
        AND c.is_nullable = 1
)
    THROW 50003, 'Widening the column did not preserve its native family, collation, and nullability.', 1;

DROP TABLE #character_metadata;
PRINT 'SQL Server character metadata checks passed.';

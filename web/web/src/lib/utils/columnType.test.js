/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { describe, expect, it } from 'vitest'
import { formatColumnType, preserveCharacterMetadata } from './columnType'
import { genUpdates } from './index'

describe('formatColumnType', () => {
  it.each([
    ['a primitive type', 'string', 'string'],
    ['an attributed string', { type: 'string', charset: 'utf8mb4', collation: 'utf8mb4_bin' }, 'string'],
    ['an attributed char', { type: 'char', length: 12, charset: 'latin1', collation: 'latin1_bin' }, 'char(12)'],
    [
      'an attributed varchar',
      { type: 'varchar', length: 100, charset: 'utf8mb4', collation: 'utf8mb4_0900_ai_ci' },
      'varchar(100)'
    ],
    ['a list', { type: 'list', containsNull: true, elementType: 'string' }, 'list<string>'],
    [
      'a list of non-null elements',
      { type: 'list', containsNull: false, elementType: 'integer' },
      'list<integer, NOT NULL>'
    ],
    [
      'a map of lists',
      {
        type: 'map',
        keyType: 'string',
        valueContainsNull: true,
        valueType: { type: 'list', containsNull: true, elementType: 'long' }
      },
      'map<string,list<long>>'
    ],
    [
      'a struct',
      {
        type: 'struct',
        fields: [
          { name: 'id', type: 'long', nullable: false },
          { name: 'tags', type: { type: 'list', containsNull: true, elementType: 'string' }, nullable: true }
        ]
      },
      'struct<id: long NOT NULL,tags: list<string>>'
    ],
    ['a union', { type: 'union', types: ['integer', 'string'] }, 'union<integer,string>'],
    ['an external type', { type: 'external', catalogString: 'FixedSizeList(4)' }, 'external(FixedSizeList(4))'],
    ['an unparsed type', { type: 'unparsed', unparsedType: 'geo' }, 'unparsed(geo)'],
    ['a missing type', undefined, ''],
    ['an object without a type field', {}, '']
  ])('formats %s', (_, type, expected) => {
    expect(formatColumnType(type)).toBe(expected)
  })
})

describe('editing attributed character columns', () => {
  it.each([
    [{ type: 'string', charset: 'utf8mb4' }, 'String'],
    [{ type: 'char', length: 12, collation: 'latin1_bin' }, 'Char(12)'],
    [{ type: 'varchar', length: 100, charset: 'utf8mb4', collation: 'utf8mb4_bin' }, 'Varchar(100)']
  ])('preserves the wire type when reserializing %o', (type, editorValue) => {
    expect(formatColumnType(type)).toBe(editorValue.toLowerCase())
    expect(preserveCharacterMetadata(type, editorValue)).toEqual(type)
  })

  it('preserves overrides on a length edit and only sends a type update for an actual change', () => {
    const type = { type: 'varchar', length: 100, charset: 'utf8mb4', collation: 'utf8mb4_bin' }
    const column = { name: 'name', uniqueId: 'name', type, nullable: true, comment: '' }
    const original = { name: 'customers', columns: [column] }
    const withColumn = updates => ({ ...original, columns: [{ ...column, ...updates }] })

    const fromEditor = preserveCharacterMetadata(type, 'Varchar(100)')
    expect(genUpdates(original, withColumn({ comment: 'updated', type: fromEditor }))).toEqual([
      { '@type': 'updateColumnComment', fieldName: ['name'], newComment: 'updated' }
    ])
    const widened = preserveCharacterMetadata(type, 'Varchar(200)')
    expect(genUpdates(original, withColumn({ type: widened }))).toEqual([
      { '@type': 'updateColumnType', fieldName: ['name'], newType: { ...type, length: 200 } }
    ])
    expect(preserveCharacterMetadata(type, 'Integer')).toBe('Integer')
  })
})

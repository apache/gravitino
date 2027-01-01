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

import { describe, expect, it, vi } from 'vitest'
import { defHttp } from '@/lib/utils/axios'
import {
  alterOntology,
  alterOntologyMapping,
  createOntologyMapping,
  exportOntology,
  importOntology,
  listMappingsByModel,
  listMappingsByOntology,
  listOntologies,
  loadOntology,
  loadOntologyMapping
} from './index'

vi.mock('@/lib/utils/axios', () => ({ defHttp: { get: vi.fn(), post: vi.fn(), put: vi.fn() } }))

const signal = new AbortController().signal
const metalake = 'demo & prod'
const ontology = 'customer#data'
const scope = { metalake, ontology }
const model = { metalake, catalog: 'lake/b', schema: 'staging+sales', semanticModel: 'order?model' }
const ontologies = '/api/metalakes/demo%20%26%20prod/ontologies'
const ontologyPath = `${ontologies}/customer%23data`

const mappings =
  '/api/metalakes/demo%20%26%20prod/catalogs/lake%2Fb/schemas/staging%2Bsales/semantic-models/order%3Fmodel/ontology-mappings'
const options = { errorMessageMode: 'none', ignoreCancelToken: true }

describe('ontology REST requests', () => {
  it('encodes each route segment and uses the mapping identifier namespace', () => {
    listOntologies(metalake, signal)
    loadOntology(scope, signal)
    listMappingsByOntology(scope, signal)
    listMappingsByModel(model, signal)
    loadOntologyMapping({ name: 'view & map', namespace: Object.values(model) }, signal)
    expect(defHttp.get.mock.calls).toEqual(
      [ontologies, ontologyPath, `${ontologyPath}/mappings`, mappings, `${mappings}/view%20%26%20map`].map(url => [
        { url, signal },
        options
      ])
    )
  })

  it.each([
    ['json', 'application/json', '{"name":"Scope"}'],
    ['yaml', 'application/yaml', 'name: Scope\n']
  ])('sends raw %s and negotiates the filename format for export', (format, type, document) => {
    importOntology({ metalake, format, document }, signal)
    expect(defHttp.post).toHaveBeenLastCalledWith(
      {
        url: `${ontologies}/ossie`,
        headers: { 'Content-Type': type },
        data: document,
        transformRequest: [expect.any(Function)],
        signal
      },
      options
    )
    expect(defHttp.post.mock.lastCall[0].transformRequest[0](document)).toBe(document)
    exportOntology({ ...scope, format })
    expect(defHttp.get).toHaveBeenLastCalledWith(
      {
        url: `${ontologyPath}/ossie`,
        headers: { Accept: expect.stringContaining(type) },
        params: { format },
        responseType: 'text'
      },
      options
    )
  })
})

it('writes ordered changes without applying request normalization to stored metadata', () => {
  const definition = { ontology: [{ concept: 'New', type: 'EntityType', description: ' preserve spaces ' }] }
  const updates = [{ '@type': 'replaceDefinition', definition }]
  alterOntology({ ...scope, updates }, signal)
  expect(defHttp.put).toHaveBeenLastCalledWith(
    { url: ontologyPath, data: { updates }, signal },
    { ...options, formatDate: false }
  )

  const mapping = { name: 'new one', ontology, definition: { conceptMappings: [] } }
  createOntologyMapping({ model, mapping }, signal)
  expect(defHttp.post).toHaveBeenLastCalledWith(
    { url: mappings, data: mapping, signal },
    { ...options, formatDate: false }
  )
  alterOntologyMapping({ model, name: 'new one', updates }, signal)
  expect(defHttp.put).toHaveBeenLastCalledWith(
    { url: `${mappings}/new%20one`, data: { updates }, signal },
    { ...options, formatDate: false }
  )
})

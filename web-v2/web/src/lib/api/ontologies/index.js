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

import { defHttp } from '@/lib/utils/axios'

const options = { errorMessageMode: 'none', ignoreCancelToken: true }
const mutationOptions = { ...options, formatDate: false }
const ontologiesPath = metalake => `/api/metalakes/${encodeURIComponent(metalake)}/ontologies`
const ontologyPath = (metalake, ontology) => `${ontologiesPath(metalake)}/${encodeURIComponent(ontology)}`

const mappingsPath = ({ metalake, catalog, schema, semanticModel }) =>
  `/api/metalakes/${encodeURIComponent(metalake)}/catalogs/${encodeURIComponent(catalog)}/schemas/${encodeURIComponent(schema)}/semantic-models/${encodeURIComponent(semanticModel)}/ontology-mappings`

export const listOntologies = (metalake, signal) => defHttp.get({ url: ontologiesPath(metalake), signal }, options)

export const loadOntology = ({ metalake, ontology }, signal) =>
  defHttp.get({ url: ontologyPath(metalake, ontology), signal }, options)

export const listMappingsByOntology = ({ metalake, ontology }, signal) =>
  defHttp.get({ url: `${ontologyPath(metalake, ontology)}/mappings`, signal }, options)

export const listMappingsByModel = (model, signal) => defHttp.get({ url: mappingsPath(model), signal }, options)

export const loadOntologyMapping = ({ namespace: [metalake, catalog, schema, semanticModel], name }, signal) =>
  defHttp.get(
    {
      url: `${mappingsPath({ metalake, catalog, schema, semanticModel })}/${encodeURIComponent(name)}`,
      signal
    },
    options
  )

export const alterOntology = ({ metalake, ontology, updates }, signal) =>
  defHttp.put({ url: ontologyPath(metalake, ontology), data: { updates }, signal }, mutationOptions)

export const createOntologyMapping = ({ model, mapping }, signal) =>
  defHttp.post({ url: mappingsPath(model), data: mapping, signal }, mutationOptions)

export const alterOntologyMapping = ({ model, name, updates }, signal) =>
  defHttp.put({ url: `${mappingsPath(model)}/${encodeURIComponent(name)}`, data: { updates }, signal }, mutationOptions)

const ossieMediaType = format => (format === 'json' ? 'application/json' : 'application/yaml')

export const importOntology = ({ metalake, document, format }, signal) =>
  defHttp.post(
    {
      url: `${ontologiesPath(metalake)}/ossie`,
      data: document,
      headers: { 'Content-Type': ossieMediaType(format) },
      transformRequest: [data => data],
      signal
    },
    options
  )

export const exportOntology = ({ metalake, ontology, format }) =>
  defHttp.get(
    {
      url: `${ontologyPath(metalake, ontology)}/ossie`,
      params: { format },
      headers: { Accept: `${ossieMediaType(format)}, application/json;q=0.8` },
      responseType: 'text'
    },
    options
  )

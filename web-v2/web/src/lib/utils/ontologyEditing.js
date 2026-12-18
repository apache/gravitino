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

import { isEqual } from 'lodash-es'
import { relationshipTarget } from './ontology'

const scalarTypes = ['Boolean', 'Date', 'DateTime', 'Decimal', 'Float', 'Integer', 'String']

export const ossieConceptNames = ['Any', ...scalarTypes]

export const replaceDefinition = definition => [{ '@type': 'replaceDefinition', definition }]

export function mergeConceptEdit(definition, original, edited) {
  const concepts = definition.ontology
  const index = original ? concepts.findIndex(item => item.concept === original.concept) : -1
  if (original && !isEqual(concepts[index], original)) {
    throw new Error('This concept changed while the editor was open. Reload the ontology before editing it again.')
  }
  if (concepts.some((item, position) => position !== index && item.concept === edited.concept)) {
    throw new Error(`A concept named "${edited.concept}" already exists.`)
  }
  if (isEqual(original, edited)) return definition

  return {
    ...definition,
    ontology: original ? concepts.map((item, position) => (position === index ? edited : item)) : [...concepts, edited]
  }
}

export function updateRelationship(concept, original, edited) {
  const relationships = concept.relationships || []
  if (relationships.some(relationship => relationship !== original && relationship.name === edited.name)) {
    throw new Error(`A relationship named "${edited.name}" already exists on this concept.`)
  }
  if (isEqual(original, edited)) return concept

  return {
    ...concept,
    relationships: original
      ? relationships.map(relationship => (relationship === original ? edited : relationship))
      : [...relationships, edited],
    ...(original &&
      concept.identifyBy?.includes(original.name) && {
        identifyBy: concept.identifyBy.map(name => (name === original.name ? edited.name : name))
      })
  }
}

export function supportsFieldMapping(concepts, name) {
  const concept = concepts.get(name)
  const isValue = target => scalarTypes.includes(target) || concepts.get(target)?.type === 'ValueType'
  if (isValue(name)) return true
  if (concept?.identifyBy?.length !== 1) return false

  return isValue(relationshipTarget(concepts, name, concept.identifyBy[0], false))
}

export function modelFieldOptions(definition) {
  return (definition?.datasets || []).flatMap(dataset =>
    (dataset.fields || []).map(field => ({
      value: JSON.stringify([dataset.name, field.name]),
      label: `${dataset.name} / ${field.name}`
    }))
  )
}

export function fieldExpression(field) {
  return JSON.parse(field)
    .map(name => (/^(?:[A-Za-z_][A-Za-z0-9_]*|"(?:[^"]|"")+")$/.test(name) ? name : `"${name.replaceAll('"', '""')}"`))
    .join('.')
}

export function addFieldMapping(definition, concept, expression) {
  const mappings = definition.conceptMappings
  const index = mappings.findIndex(item => item.concept === concept)
  const existing = mappings[index]
  const objects = existing?.objectMappings || []
  if (
    mappings.some(
      item =>
        item.concept === concept &&
        item.objectMappings?.some(
          object =>
            (!object.concept || object.concept === concept) &&
            !object.referentMappings?.length &&
            object.expression === expression
        )
    )
  )
    return definition
  const entry = { ...existing, concept, objectMappings: [...objects, { expression }] }

  return {
    ...definition,
    conceptMappings: existing
      ? mappings.map((item, position) => (position === index ? entry : item))
      : [...mappings, entry]
  }
}

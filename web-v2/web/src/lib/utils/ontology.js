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

import { ROUTES } from '@/config/routes'

export const ontologyHref = (metalake, ontology, concept) => {
  const params = new URLSearchParams({ metalake })
  if (ontology) params.set('ontology', ontology)
  if (concept) params.set('concept', concept)

  return `${ROUTES.Ontologies}?${params}`
}

export const modelHref = ([metalake, catalog, schema, semanticModel]) =>
  `${ROUTES.Catalogs}?${new URLSearchParams({ metalake, catalogType: 'relational', catalog, schema, semanticModel, semanticModelTab: 'Mappings' })}`

export const mappingKey = ({ namespace, name }) => JSON.stringify([...namespace, name])

// Match the built-in concepts accepted by OntologyReferences on the server.
const builtInConcepts = ['Any', 'Boolean', 'Date', 'DateTime', 'Decimal', 'Float', 'Integer', 'String']

export function indexConcepts(definition) {
  const concepts = new Map((definition.ontology || []).map(concept => [concept.concept, concept]))

  // Ossie relationships can refer to built-in concepts outside the ontology's declarations.
  for (const concept of concepts.values()) {
    for (const relationship of concept.relationships || []) {
      for (const role of relationship.roles || []) {
        if (!concepts.has(role.concept)) concepts.set(role.concept, { concept: role.concept })
      }
    }
  }

  for (const concept of builtInConcepts) {
    if (!concepts.has(concept)) concepts.set(concept, { concept })
  }

  return concepts
}

export function getConceptNeighborhood(concepts, selected) {
  const neighbors = new Map()
  const local = []

  const connect = (neighbor, edge) => {
    if (!neighbors.has(neighbor)) neighbors.set(neighbor, [])
    neighbors.get(neighbor).push(edge)
  }
  for (const [source, concept] of concepts) {
    for (const relationship of concept.relationships || []) {
      const roles = relationship.roles || []
      if (source === selected && !roles.length) local.push({ relationship, direction: 'unary' })
      for (const [roleIndex, role] of roles.entries()) {
        const edge = { source, relationship, role, roleIndex }
        if (source === selected && role.concept === selected) local.push({ ...edge, direction: 'self' })
        else if (source === selected) connect(role.concept, { ...edge, direction: 'outgoing' })
        else if (role.concept === selected) connect(source, { ...edge, direction: 'incoming' })
      }
    }
  }

  return { neighbors, local }
}

function relationshipTarget(concepts, concept, reference) {
  if (!concepts || !concept || !reference) return undefined
  const separator = reference.indexOf('.')
  const name = separator < 0 ? reference : reference.slice(separator + 1)
  const qualifier = separator < 0 ? concept : reference.slice(0, separator)
  const remaining = [qualifier]
  const visited = new Set()

  // Follow the same depth-first order as the server's lookup of inherited relationships.
  while (remaining.length) {
    const current = remaining.pop()
    if (visited.has(current)) continue
    visited.add(current)
    const declaration = concepts.get(current)
    const match = declaration?.relationships?.find(relationship => relationship.name === name)
    if (match) return match.roles?.at(-1)?.concept
    remaining.push(...[...(declaration?.extends || [])].reverse())
  }

  return undefined
}

export function describeConceptMappings(definition, concepts) {
  return (definition?.conceptMappings || []).map(mapping => {
    const targets = new Set([mapping.concept])
    const expressions = []

    const visitObject = (object, inferred, path) => {
      const target = object.concept || inferred
      if (target) targets.add(target)
      if (object.expression) expressions.push({ expression: object.expression, path, target })
      for (const referent of object.referentMappings || []) {
        visitObject(referent, relationshipTarget(concepts, target, referent.relationship), [
          ...path,
          referent.relationship
        ])
      }
    }

    const visitLink = (link, path, root = false) => {
      const linkPath = link.relationship ? [...path, link.relationship] : path
      const target = root ? mapping.concept : relationshipTarget(concepts, mapping.concept, link.relationship)
      visitObject(link.objectMapping, target, linkPath)
      for (const child of link.children || []) visitLink(child, linkPath)
    }
    for (const object of mapping.objectMappings || []) visitObject(object, mapping.concept, [])
    for (const link of mapping.linkMappings || []) visitLink(link, [], true)

    return { concept: mapping.concept, targets, expressions }
  })
}

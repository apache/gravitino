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
import { indexConcepts } from './ontology'
import {
  addFieldMapping,
  fieldExpression,
  mergeConceptEdit,
  modelFieldOptions,
  supportsFieldMapping,
  updateRelationship
} from './ontologyEditing'

const role = { concept: 'String', annotations: { example: 'preserved' } }
const relationship = { name: 'code', roles: [role], verbalizes: ['{Customer} has a code'], iri: 'urn:code' }

const customer = {
  concept: 'Customer',
  type: 'EntityType',
  identifyBy: ['code'],
  relationships: [relationship],
  annotations: { ext: { nested: true } }
}
const unrelated = { concept: 'Order', type: 'EntityType', description: 'Latest order description' }
const definition = { prefixes: { test: 'https://example.test/' }, ontology: [customer, unrelated] }

describe('editing ontology definitions', () => {
  it('merges a single concept change with the latest other concepts and top-level metadata', () => {
    const changed = { ...customer, description: 'Updated description' }
    expect(mergeConceptEdit(definition, customer, changed)).toEqual({ ...definition, ontology: [changed, unrelated] })
    expect(mergeConceptEdit(definition, customer, customer)).toBe(definition)
    expect(mergeConceptEdit(definition, undefined, { concept: 'Product', type: 'EntityType' }).ontology).toHaveLength(3)
  })

  it('rejects stale concept edits and duplicate names', () => {
    expect(() => mergeConceptEdit(definition, { ...customer, description: 'Old description' }, customer)).toThrow(
      'changed'
    )
    expect(() => mergeConceptEdit(definition, { ...customer, concept: 'Missing' }, customer)).toThrow('changed')
    expect(() => mergeConceptEdit(definition, customer, { ...customer, concept: 'Order' })).toThrow('already exists')
  })

  it('changes an identifying relationship and the owner identity atomically, preserving role metadata', () => {
    const changed = { ...relationship, name: 'identifier' }
    expect(updateRelationship(customer, relationship, changed)).toEqual({
      ...customer,
      identifyBy: ['identifier'],
      relationships: [changed]
    })
    expect(updateRelationship(customer, relationship, { ...relationship })).toBe(customer)
    expect(() => updateRelationship(customer, undefined, relationship)).toThrow('already exists')
    expect(
      updateRelationship(customer, undefined, { name: 'active', verbalizes: ['{Customer} is active'] }).relationships
    ).toHaveLength(2)
  })
})

describe('mapping a semantic model field', () => {
  it('supports scalar concepts and inherited single-value identifiers, including dotted relationship names', () => {
    const concepts = indexConcepts({
      ontology: [
        customer,
        unrelated,
        { concept: 'Code', type: 'ValueType' },
        { concept: 'Member', type: 'EntityType', extends: ['Customer'], identifyBy: ['code'] },
        {
          concept: 'Qualified',
          type: 'EntityType',
          identifyBy: ['sku.code'],
          relationships: [{ name: 'sku.code', roles: [{ concept: 'Code' }] }]
        },
        { concept: 'Composite', type: 'EntityType', identifyBy: ['a', 'b'] },
        {
          concept: 'EntityIdentity',
          type: 'EntityType',
          identifyBy: ['order'],
          relationships: [{ name: 'order', roles: [{ concept: 'Order' }] }]
        }
      ]
    })
    expect(
      ['Customer', 'Code', 'Member', 'Qualified', 'String'].every(name => supportsFieldMapping(concepts, name))
    ).toBe(true)
    expect(
      ['Order', 'Composite', 'EntityIdentity', 'Any', 'Missing'].every(name => !supportsFieldMapping(concepts, name))
    ).toBe(true)
  })

  it('qualifies fields by dataset and escapes names that require quoting without losing which field was selected', () => {
    const fields = modelFieldOptions({
      datasets: [
        { name: 'Customers', fields: [{ name: 'id' }] },
        { name: 'Customer.Archive', fields: [{ name: 'order "id"' }] },
        { name: 'Empty' }
      ]
    })
    expect(fields.map(field => fieldExpression(field.value))).toEqual([
      'Customers.id',
      '"Customer.Archive"."order ""id"""'
    ])
    expect(fieldExpression(JSON.stringify(['"Order"', '"ID"']))).toBe('"Order"."ID"')
    expect(modelFieldOptions(null)).toEqual([])
  })

  it('preserves existing links, extensions and other concepts, and makes an exact duplicate a no-op', () => {
    const existing = {
      conceptMappings: [
        { concept: 'Customer', linkMappings: [{ objectMapping: { expression: 'a.id' } }] },
        { concept: 'Order', objectMappings: [{ expression: 'orders.id' }] }
      ],
      nonportableExtensions: [{ vendorName: 'vendor', data: { whitespace: ' keep ' } }]
    }
    const updated = addFieldMapping(existing, 'Customer', 'b.id')
    expect(updated.conceptMappings[0]).toEqual({
      ...existing.conceptMappings[0],
      objectMappings: [{ expression: 'b.id' }]
    })
    expect(updated.conceptMappings[1]).toBe(existing.conceptMappings[1])
    expect(updated.nonportableExtensions).toBe(existing.nonportableExtensions)
    expect(addFieldMapping(updated, 'Customer', 'b.id')).toBe(updated)
    expect(addFieldMapping(updated, 'Code', 'b.id').conceptMappings.at(-1)).toEqual({
      concept: 'Code',
      objectMappings: [{ expression: 'b.id' }]
    })
  })
})

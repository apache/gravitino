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
import { describeConceptMappings, getConceptNeighborhood, indexConcepts, mappingKey } from './ontology'

const concepts = indexConcepts({
  ontology: [
    {
      concept: 'Order',
      extends: ['Base'],
      relationships: [
        {
          name: 'approval',
          roles: [
            { concept: 'Customer', name: 'buyer' },
            { concept: 'Customer', name: 'approver' }
          ]
        },
        { name: 'parent', roles: [{ concept: 'Order', name: 'parent' }] },
        { name: 'pending' }
      ]
    },
    { concept: 'Base', relationships: [{ name: 'id', roles: [{ concept: 'String' }] }] },
    {
      concept: 'Customer',
      relationships: [
        { name: 'firstOrder', roles: [{ concept: 'Order' }] },
        { name: 'code', roles: [{ concept: 'String' }] }
      ]
    },
    { concept: 'Disconnected' }
  ]
})

describe('ontology graph and mapping presentation', () => {
  it('groups parallel roles and preserves incoming, outgoing, unary and self relationships', () => {
    const graph = getConceptNeighborhood(concepts, 'Order')
    expect([...graph.neighbors.keys()]).toEqual(['Customer'])
    expect(
      graph.neighbors.get('Customer').map(edge => [edge.relationship.name, edge.role.name, edge.direction])
    ).toEqual([
      ['approval', 'buyer', 'outgoing'],
      ['approval', 'approver', 'outgoing'],
      ['firstOrder', undefined, 'incoming']
    ])
    expect(graph.local.map(edge => [edge.relationship.name, edge.direction])).toEqual([
      ['parent', 'self'],
      ['pending', 'unary']
    ])
    expect(concepts.get('String')).toEqual({ concept: 'String' })
    expect(getConceptNeighborhood(concepts, 'String').neighbors.size).toBe(2)
    expect(getConceptNeighborhood(concepts, 'Disconnected').neighbors.size).toBe(0)
  })

  it('uses nested and inherited relationship references to identify mapped concepts and retains raw expressions', () => {
    const definition = {
      conceptMappings: [
        {
          concept: 'Order',
          objectMappings: [{ referentMappings: [{ relationship: 'Base.id', expression: 'ORDERS.id' }] }],
          linkMappings: [
            {
              objectMapping: { referentMappings: [{ relationship: 'id', expression: 'ORDERS.id' }] },
              children: [
                {
                  relationship: 'approval',
                  objectMapping: {
                    concept: 'Customer',
                    referentMappings: [{ relationship: 'code', expression: 'coalesce(ORDERS.approver, ORDERS.buyer)' }]
                  }
                }
              ]
            }
          ]
        }
      ]
    }
    const [row] = describeConceptMappings(definition, concepts)
    expect([...row.targets]).toEqual(['Order', 'String', 'Customer'])
    expect(row.expressions).toEqual([
      { path: ['Base.id'], expression: 'ORDERS.id', target: 'String' },
      { path: ['id'], expression: 'ORDERS.id', target: 'String' },
      { path: ['approval', 'code'], expression: 'coalesce(ORDERS.approver, ORDERS.buyer)', target: 'String' }
    ])
    expect(describeConceptMappings(definition)[0].expressions.map(({ expression }) => expression)).toEqual(
      row.expressions.map(({ expression }) => expression)
    )
  })

  it('keeps identifiers with dots and otherwise identical model names distinct', () => {
    expect(mappingKey({ namespace: ['demo', 'a.b', 'c', 'model'], name: 'map' })).not.toBe(
      mappingKey({ namespace: ['demo', 'a', 'b.c', 'model'], name: 'map' })
    )
  })
})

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

import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { act } from 'react'
import { Simulate } from 'react-dom/test-utils'
import { createRoot } from 'react-dom/client'
import { defHttp } from '@/lib/utils/axios'
import OntologiesPage from './page'
import { loadMappingDetails } from './useOntologyRequest'

const navigation = vi.hoisted(() => ({ params: null, push: vi.fn(), replace: vi.fn() }))
vi.mock('next/navigation', () => ({
  useRouter: () => navigation,
  useSearchParams: () => navigation.params
}))
vi.mock('next/link', () => ({ default: props => <a {...props} /> }))
vi.mock('@/lib/utils/axios', () => ({ defHttp: { get: vi.fn(), post: vi.fn(), put: vi.fn() } }))

const ontology = {
  name: 'Commerce',
  definition: {
    ontology: [
      {
        concept: 'Customer',
        type: 'EntityType',
        description: 'Party that places an order',
        identifyBy: ['code'],
        derivedBy: ['Customer derivation'],
        requires: ['Customer rule'],
        relationships: [
          { name: 'code', roles: [{ concept: 'Customer Code' }], verbalizes: ['{Customer} has {Customer Code}'] }
        ]
      },
      { concept: 'Customer Code', type: 'ValueType' },
      { concept: 'Order', type: 'EntityType' }
    ]
  }
}
const identifier = { name: 'match', namespace: ['demo', 'catalog A', 'customer & sales', 'Sales model'] }

const mapping = {
  name: 'match',
  ontology: 'Commerce',
  definition: {
    conceptMappings: [
      {
        concept: 'Customer',
        objectMappings: [{ referentMappings: [{ relationship: 'code', expression: 'CUSTOMERS.code' }] }]
      }
    ]
  }
}

let container
let root
beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal('IS_REACT_ACT_ENVIRONMENT', true)
  const getComputedStyle = window.getComputedStyle
  vi.spyOn(window, 'getComputedStyle').mockImplementation(element => getComputedStyle(element))
  vi.stubGlobal(
    'ResizeObserver',
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    }
  )
  vi.stubGlobal('matchMedia', () => ({ matches: false, addListener() {}, removeListener() {} }))
  navigation.params = new URLSearchParams({ metalake: 'demo' })
  defHttp.get.mockImplementation(async ({ url }) => {
    if (url.endsWith('/ontologies')) return { names: ['Commerce'] }
    if (url.endsWith('/ontologies/Commerce')) return { ontology }
    if (url.endsWith('/Commerce/mappings')) return { identifiers: [identifier] }
    if (url.endsWith('/ontology-mappings/match')) return { ontologyMapping: mapping }
    throw new Error(`Unexpected request: ${url}`)
  })
  container = document.createElement('div')
  document.body.appendChild(container)
  root = createRoot(container)
})

afterEach(async () => {
  await act(async () => root.unmount())
  container.remove()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

const render = () => act(async () => root.render(<OntologiesPage />))
const find = (selector, text) => [...document.querySelectorAll(selector)].find(node => node.textContent.trim() === text)
const click = (selector, text) => act(async () => find(selector, text).click())

it('shows the graph, concept rules and matching model links across catalogs', async () => {
  await render()
  expect(container.querySelector('[aria-label="Ontology relationship graph"]').textContent).toContain(
    '{Customer} has {Customer Code}'
  )
  const details = container.querySelector('[aria-label="Concept details"]')
  expect(details.textContent).toContain('Party that places an order')
  expect(details.textContent).toContain('Customer derivation')
  expect(details.textContent).toContain('Customer rule')
  expect(details.textContent).toContain('Identitycode')
  expect(find('a', 'catalog A / customer & sales / Sales model').getAttribute('href')).toBe(
    '/catalogs?metalake=demo&catalogType=relational&catalog=catalog+A&schema=customer+%26+sales&semanticModel=Sales+model&semanticModelTab=Mappings'
  )

  await click('button', 'Customer Code')
  expect(navigation.replace).toHaveBeenCalledWith('/ontologies?metalake=demo&ontology=Commerce&concept=Customer+Code', {
    scroll: false
  })
  navigation.params = new URLSearchParams({ metalake: 'demo', ontology: 'Commerce', concept: 'Customer Code' })
  await render()
  expect(details.querySelector('h4').textContent).toBe('Customer Code')
  expect(details.textContent).toContain('Sales model')
  expect(defHttp.get.mock.calls.filter(([request]) => request.url.endsWith('/Commerce/mappings'))).toHaveLength(1)

  navigation.params.set('concept', 'Order')
  await render()
  expect(details.textContent).toContain('No visible mappings for this concept.')
})

it('retains successful mappings when one lookup fails and retries the missing results', async () => {
  const regular = defHttp.get.getMockImplementation()
  const second = { ...identifier, name: 'second', namespace: ['demo', 'other', 'sales', 'Orders'] }
  let denied = true
  defHttp.get.mockImplementation(async config => {
    if (config.url.endsWith('/Commerce/mappings')) return { identifiers: [identifier, second] }
    if (config.url.endsWith('/ontology-mappings/second')) {
      if (denied) throw new Error('Forbidden')

      return { ontologyMapping: { ...mapping, name: 'second' } }
    }

    return regular(config)
  })
  await render()
  expect(container.textContent).toContain('1 mapping could not be loaded')
  expect(container.textContent).toContain('Sales model')
  expect(container.textContent).not.toContain('other / sales / Orders')
  denied = false
  await click('button', 'Retry')
  expect(container.textContent).toContain('other / sales / Orders')
  expect(container.textContent).not.toContain('could not be loaded')
})

it('aborts stale requests when switching metalakes and shows an empty list for the new scope', async () => {
  let resolve
  let signal
  defHttp.get.mockImplementation(config => {
    if (config.url === '/api/metalakes/demo/ontologies') {
      signal = config.signal

      return new Promise(done => {
        resolve = done
      })
    }

    return Promise.resolve({ names: [] })
  })
  await render()
  navigation.params = new URLSearchParams({ metalake: 'new' })
  await render()
  expect(signal.aborted).toBe(true)
  await act(async () => resolve({ names: ['Stale'] }))
  expect(container.textContent).toContain('No ontologies in this metalake')
  expect(container.textContent).not.toContain('Stale')
})

it('reports import conflicts, retains the selected file and opens the imported ontology after retry', async () => {
  const content = '{"name":"New & renamed","ontology":[]}'
  defHttp.post
    .mockRejectedValueOnce({ response: { status: 409, data: { message: 'Ontology already exists' } } })
    .mockResolvedValueOnce({ ontology: { name: 'New & renamed' } })
  await render()
  await click('button', 'Import Ossie')
  const input = document.querySelector('input[type=file]')
  Object.defineProperty(input, 'files', {
    configurable: true,
    value: [{ name: 'invalid.txt', text: async () => 'bad' }]
  })
  await act(async () => input.dispatchEvent(new Event('change', { bubbles: true })))
  expect(find('button', 'Import').disabled).toBe(true)
  Object.defineProperty(input, 'files', { value: [{ name: 'ontology.JSON', text: async () => content }] })
  await act(async () => input.dispatchEvent(new Event('change', { bubbles: true })))
  await click('button', 'Import')
  expect(document.body.textContent).toContain('Ontology already exists')
  expect(defHttp.post.mock.lastCall[0].data).toBe(content)
  expect(defHttp.post.mock.lastCall[0].headers['Content-Type']).toBe('application/json')
  await click('button', 'Import')
  expect(navigation.push).toHaveBeenCalledWith('/ontologies?metalake=demo&ontology=New+%26+renamed')
  expect(defHttp.get.mock.calls.filter(([request]) => request.url.endsWith('/ontologies'))).toHaveLength(2)
})

it('limits mapping fetch concurrency and skips queued requests after cancellation', async () => {
  const controller = new AbortController()
  const firstBatch = []
  defHttp.get.mockImplementation(() => new Promise(resolve => firstBatch.push(resolve)))
  const identifiers = Array.from({ length: 12 }, (_, index) => ({ ...identifier, name: String(index) }))
  const details = loadMappingDetails({ identifiers }, controller.signal)
  expect(firstBatch).toHaveLength(6)
  controller.abort()
  firstBatch.forEach(resolve => resolve({ ontologyMapping: mapping }))
  expect((await details).entries).toHaveLength(6)
  expect(defHttp.get).toHaveBeenCalledTimes(6)
})

const changeEditInput = (name, value) =>
  act(async () => {
    const input = document.querySelector('#ontology-editor_' + name)
    input.value = value
    Simulate.change(input)
  })

it('adds a concept using an ordered definition change and focuses the saved concept', async () => {
  defHttp.put.mockResolvedValue({})
  await render()
  await click('button', 'Add concept')
  await changeEditInput('concept', ' VIP ')
  await changeEditInput('description', 'Priority customer')
  await click('button', 'Save')
  const update = defHttp.put.mock.lastCall[0].data.updates[0]
  expect(update['@type']).toBe('replaceDefinition')
  expect(update.definition.ontology).toEqual([
    ...ontology.definition.ontology,
    { concept: 'VIP', description: 'Priority customer', type: 'EntityType' }
  ])
  expect(navigation.replace).toHaveBeenCalledWith('/ontologies?metalake=demo&ontology=Commerce&concept=VIP', {
    scroll: false
  })
})

it('shows the server-authorized mapping conflicts and retains a relationship edit for correction', async () => {
  const message =
    'Ontology Commerce is used by catalog.schema.Model.match at $.conceptMappings[0], 1 mapping the caller cannot load'
  defHttp.put.mockRejectedValueOnce({ response: { status: 409, data: { type: 'OntologyInUseException', message } } })
  await render()
  await act(async () => document.querySelector('button[aria-label="Edit relationship code"]').click())
  await changeEditInput('name', 'identifier')
  await click('button', 'Save')
  expect(document.body.textContent).toContain('Ontology change blocked by live mappings')
  expect(document.body.textContent).toContain(message)
  expect(document.querySelector('#ontology-editor_name').value).toBe('identifier')
  const concept = defHttp.put.mock.lastCall[0].data.updates[0].definition.ontology[0]
  expect(concept.identifyBy).toEqual(['identifier'])
  expect(concept.relationships).toEqual([{ ...ontology.definition.ontology[0].relationships[0], name: 'identifier' }])
})

it('does not overwrite a concept that changed while an editor was open', async () => {
  await render()
  await click('button', 'Edit concept')
  await changeEditInput('description', 'My update')
  defHttp.get.mockResolvedValueOnce({
    ontology: {
      ...ontology,
      definition: {
        ontology: [
          { ...ontology.definition.ontology[0], description: 'Someone else updated it' },
          ...ontology.definition.ontology.slice(1)
        ]
      }
    }
  })
  await click('button', 'Save')
  expect(document.body.textContent).toContain('This concept changed while the editor was open')
  expect(document.querySelector('#ontology-editor_description').value).toBe('My update')
  expect(defHttp.put).not.toHaveBeenCalled()
})

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { afterEach, expect, it, vi } from 'vitest'
import { act } from 'react'
import { createRoot } from 'react-dom/client'
import PoliciesPage from './page'

const state = vi.hoisted(() => ({ params: new URLSearchParams('metalake=demo') }))
vi.mock('next/navigation', () => ({ useSearchParams: () => state.params, useRouter: () => ({ push: vi.fn() }) }))
vi.mock('@/lib/hooks/useStore', () => ({
  useAppDispatch: () => vi.fn(),
  useAppSelector: selector =>
    selector({
      auth: { anthEnable: false },
      policies: {
        policiesData: [
          { name: 'pii_masking', enabled: true, audit: { createTime: '2026-01-01T00:00:00Z' } },
          { name: 'row_filter', enabled: true, audit: { createTime: '2026-01-01T00:00:00Z' } }
        ]
      }
    })
}))
vi.mock('@/lib/store/policies', () => ({
  fetchPolicies: args => ({ type: 'fetchPolicies', args }),
  deletePolicy: vi.fn(),
  getPolicyDetails: vi.fn(),
  enableOrDisablePolicy: vi.fn()
}))
vi.mock('react-antd-column-resize', () => ({
  useAntdColumnResize: getColumns => ({ resizableColumns: getColumns().columns, components: {}, tableWidth: 500 })
}))
vi.mock('./CreatePolicyDialog', () => ({ default: () => null }))
vi.mock('antd', async importOriginal => {
  const antd = await importOriginal()

  return {
    ...antd,
    Table: ({ dataSource }) => (
      <ul>
        {(dataSource ?? []).map(record => (
          <li key={record.key}>{record.name}</li>
        ))}
      </ul>
    )
  }
})

let root
let container
afterEach(async () => {
  if (root) await act(async () => root.unmount())
  container?.remove()
})

const renderPage = async query => {
  state.params = new URLSearchParams(query)
  container = document.createElement('div')
  document.body.appendChild(container)
  root = createRoot(container)
  await act(async () => root.render(<PoliciesPage />))

  return {
    names: [...container.querySelectorAll('li')].map(li => li.textContent),
    search: container.querySelector('input[name="searchCatalogInput"]').value
  }
}

it('lists every policy when no policy is given', async () => {
  const { names, search } = await renderPage('metalake=demo')
  expect(names).toEqual(['pii_masking', 'row_filter'])
  expect(search).toBe('')
})

it('filters to the policy named in the query, as linked from a policy chip', async () => {
  const { names, search } = await renderPage('metalake=demo&policy=pii_masking')
  expect(names).toEqual(['pii_masking'])
  expect(search).toBe('pii_masking')
})

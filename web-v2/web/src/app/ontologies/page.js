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

'use client'

import { useCallback, useState } from 'react'
import { Button, Empty, Flex, Select, Spin, Typography } from 'antd'
import { useRouter, useSearchParams } from 'next/navigation'
import SectionContainer from '@/components/SectionContainer'
import { listOntologies } from '@/lib/api/ontologies'
import { ontologyHref } from '@/lib/utils/ontology'
import OntologyDetails from './OntologyDetails'
import OntologyImportDialog from './OntologyImportDialog'
import OntologyRequestAlert from './OntologyRequestAlert'
import { useOntologyRequest } from './useOntologyRequest'

function OntologyBrowser({ metalake, ontology, concept }) {
  const router = useRouter()
  const [importOpen, setImportOpen] = useState(false)
  const load = useCallback(signal => listOntologies(metalake, signal), [metalake])
  const { data, error, loading, retry } = useOntologyRequest(load)
  const names = [...(data?.names || [])].sort((a, b) => a.localeCompare(b))
  const selected = ontology || names[0]

  return (
    <>
      <Flex justify='space-between' align='center' wrap='wrap' gap={12} className='mb-4'>
        <Typography.Title level={2} className='!mb-0'>
          Ontologies
        </Typography.Title>
        <Button type='primary' onClick={() => setImportOpen(true)}>
          Import Ossie
        </Button>
      </Flex>
      {error && <OntologyRequestAlert error={error} retry={retry} />}
      {names.length > 0 && (
        <Select
          aria-label='Ontology'
          className='mb-4 min-w-60'
          showSearch
          value={selected}
          options={names.map(name => ({ label: name, value: name }))}
          onChange={name => router.push(ontologyHref(metalake, name))}
        />
      )}
      {selected ? (
        <OntologyDetails
          key={selected}
          metalake={metalake}
          ontology={selected}
          concept={concept}
          onSelectConcept={name => router.replace(ontologyHref(metalake, selected, name), { scroll: false })}
        />
      ) : loading ? (
        <Spin aria-label='Loading ontologies' />
      ) : (
        !error && <Empty description='No ontologies in this metalake' />
      )}
      {importOpen && (
        <OntologyImportDialog
          metalake={metalake}
          onClose={() => setImportOpen(false)}
          onImported={name => {
            setImportOpen(false)
            retry()
            router.push(ontologyHref(metalake, name))
          }}
        />
      )}
    </>
  )
}

export default function OntologiesPage() {
  const params = useSearchParams()
  const metalake = params.get('metalake')

  return (
    <SectionContainer classProps='overflow-auto'>
      {metalake ? (
        <OntologyBrowser
          key={metalake}
          metalake={metalake}
          ontology={params.get('ontology')}
          concept={params.get('concept')}
        />
      ) : (
        <Empty description='Select a metalake to browse its ontologies' />
      )}
    </SectionContainer>
  )
}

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

import { useCallback, useMemo } from 'react'
import { Button, Descriptions, Empty, Flex, Spin, Typography } from 'antd'
import Link from 'next/link'
import OssieExport from '@/components/OssieExport'
import { exportOntology, listMappingsByOntology, loadOntology } from '@/lib/api/ontologies'
import { describeConceptMappings, indexConcepts, mappingKey, modelHref } from '@/lib/utils/ontology'
import OntologyGraph from './OntologyGraph'
import OntologyRequestAlert from './OntologyRequestAlert'
import { loadMappingDetails, useOntologyRequest } from './useOntologyRequest'

function MappedModels({ metalake, ontology, concepts, selected }) {
  const load = useCallback(
    async signal => loadMappingDetails(await listMappingsByOntology({ metalake, ontology }, signal), signal),
    [metalake, ontology]
  )
  const { data, error, loading, retry } = useOntologyRequest(load)

  const matches = useMemo(
    () =>
      (data?.entries || [])
        .map(entry => ({
          ...entry,
          concepts: describeConceptMappings(entry.mapping.definition, concepts).filter(row => row.targets.has(selected))
        }))
        .filter(entry => entry.concepts.length > 0),
    [data, concepts, selected]
  )

  return (
    <>
      <Typography.Title level={5}>Mapped semantic models</Typography.Title>
      {(error || data?.failed > 0) && <OntologyRequestAlert error={error} failed={data?.failed} retry={retry} />}
      {loading && <Spin aria-label='Loading mapped semantic models' />}
      {!loading && !error && !matches.length && (
        <Typography.Text type='secondary'>
          {data?.failed ? 'No matching mappings could be confirmed.' : 'No visible mappings for this concept.'}
        </Typography.Text>
      )}
      {matches.length > 0 && (
        <ul className='m-0 list-disc space-y-2 pl-5'>
          {matches.map(({ identifier, mapping, concepts: matchingConcepts }) => (
            <li key={mappingKey(identifier)}>
              <Link href={modelHref(identifier.namespace)} className='break-all'>
                {identifier.namespace.slice(1).join(' / ')}
              </Link>
              <div className='break-words text-textSecondary'>
                <span>{mapping.name}</span>
                <span> · {matchingConcepts.map(row => row.concept).join(', ')}</span>
              </div>
            </li>
          ))}
        </ul>
      )}
    </>
  )
}

const conceptProperties = [
  ['Type', 'type'],
  ['Description', 'description'],
  ['IRI', 'iri'],
  ['Extends', 'extends'],
  ['Identity', 'identifyBy'],
  ['Derivation rules', 'derivedBy'],
  ['Requirements', 'requires']
]

export default function OntologyDetails({ metalake, ontology, concept, onSelectConcept }) {
  const load = useCallback(signal => loadOntology({ metalake, ontology }, signal), [metalake, ontology])
  const { data, error, loading, retry } = useOntologyRequest(load)
  const details = data?.ontology
  const concepts = useMemo(() => indexConcepts(details?.definition || {}), [details])
  const first = details?.definition?.ontology?.[0]
  const selected = concept == null ? first : concepts.get(concept)

  if (loading) return <Spin aria-label='Loading ontology' />
  if (error) return <OntologyRequestAlert error={error} retry={retry} />
  if (!details) return <Empty description='Ontology details are unavailable' />

  return (
    <>
      <Flex align='start' justify='space-between' wrap='wrap' gap={12} className='mb-3'>
        <div className='min-w-0 break-words'>
          <Typography.Title level={3} className='!mb-1'>
            {details.name}
          </Typography.Title>
          {details.comment && <Typography.Paragraph className='!mb-0'>{details.comment}</Typography.Paragraph>}
        </div>
        <OssieExport name={ontology} loadDocument={format => exportOntology({ metalake, ontology, format })} />
      </Flex>
      {selected ? (
        <div className='grid gap-4 xl:grid-cols-[minmax(0,2fr)_minmax(0,1fr)]'>
          <OntologyGraph concepts={concepts} selected={selected.concept} onSelect={onSelectConcept} />
          <section aria-label='Concept details' className='min-w-0 break-words rounded border border-borderColor p-4'>
            <Typography.Title level={4}>{selected.concept}</Typography.Title>
            <Descriptions
              size='small'
              column={1}
              layout='vertical'
              className='mb-4'
              items={conceptProperties
                .filter(([, key]) => (Array.isArray(selected[key]) ? selected[key].length : selected[key]))
                .map(([label, key]) => ({
                  key,
                  label,
                  children: Array.isArray(selected[key]) ? (
                    <ul className='m-0 list-disc pl-5'>
                      {selected[key].map((item, index) => (
                        <li key={index}>{item}</li>
                      ))}
                    </ul>
                  ) : (
                    selected[key]
                  )
                }))}
            />
            <MappedModels metalake={metalake} ontology={ontology} concepts={concepts} selected={selected.concept} />
          </section>
        </div>
      ) : (
        <Empty
          description={
            concept == null ? 'No concepts in this ontology' : `Concept “${concept}” was not found in this ontology.`
          }
        >
          {first && <Button onClick={() => onSelectConcept(first.concept)}>Browse concepts</Button>}
        </Empty>
      )}
    </>
  )
}

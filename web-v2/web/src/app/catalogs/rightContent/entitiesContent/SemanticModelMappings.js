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

import { useCallback, useState } from 'react'
import { Button, Empty, Spin, Table, Tooltip, Typography } from 'antd'
import Link from 'next/link'
import { listMappingsByModel } from '@/lib/api/ontologies'
import { modelFieldOptions } from '@/lib/utils/ontologyEditing'
import MapOntologyFieldDialog from './MapOntologyFieldDialog'
import { describeConceptMappings, mappingKey, ontologyHref } from '@/lib/utils/ontology'
import OntologyRequestAlert from '@/app/ontologies/OntologyRequestAlert'
import { loadMappingDetails, useOntologyRequest } from '@/app/ontologies/useOntologyRequest'

export default function SemanticModelMappings({ metalake, catalog, schema, semanticModel, definition }) {
  const [mappingOpen, setMappingOpen] = useState(false)

  const load = useCallback(
    async signal =>
      loadMappingDetails(await listMappingsByModel({ metalake, catalog, schema, semanticModel }, signal), signal),
    [metalake, catalog, schema, semanticModel]
  )
  const { data, error, loading, retry } = useOntologyRequest(load)

  if (loading) return <Spin aria-label='Loading ontology mappings' />

  const rows = (data?.entries || []).flatMap(({ identifier, mapping }) =>
    describeConceptMappings(mapping.definition).map((row, index) => ({
      ...row,
      key: JSON.stringify([mappingKey(identifier), index]),
      ontology: mapping.ontology,
      mappingName: mapping.name
    }))
  )

  const hasFields = modelFieldOptions(definition).length > 0

  const columns = [
    { title: 'Mapping', dataIndex: 'mappingName' },
    {
      title: 'Ontology',
      dataIndex: 'ontology',
      render: name => <Link href={ontologyHref(metalake, name)}>{name}</Link>
    },
    {
      title: 'Concept',
      dataIndex: 'concept',
      render: (concept, row) => <Link href={ontologyHref(metalake, row.ontology, concept)}>{concept}</Link>
    },
    {
      title: 'Source fields and expressions',
      dataIndex: 'expressions',
      render: (expressions, row) =>
        expressions.length ? (
          <ul className='m-0 list-none space-y-2 p-0'>
            {expressions.map(({ path, target, expression }, index) => (
              <li key={index}>
                {(path.length > 0 || (target && target !== row.concept)) && (
                  <Typography.Text type='secondary' className='block'>
                    {path.join(' / ')}
                    {target && target !== row.concept && (
                      <>
                        {path.length > 0 ? ' · ' : ''}
                        <Link href={ontologyHref(metalake, row.ontology, target)}>{target}</Link>
                      </>
                    )}
                  </Typography.Text>
                )}
                <code className='whitespace-pre-wrap break-all'>{expression}</code>
              </li>
            ))}
          </ul>
        ) : (
          '—'
        )
    }
  ]

  return (
    <section aria-label='Ontology mappings' className='min-h-0 overflow-auto'>
      <Tooltip title={hasFields ? undefined : 'This semantic model has no declared fields.'}>
        <span className='mb-3 inline-block'>
          <Button disabled={!hasFields} onClick={() => setMappingOpen(true)}>
            Map field
          </Button>
        </span>
      </Tooltip>
      {(error || data?.failed > 0) && <OntologyRequestAlert error={error} failed={data?.failed} retry={retry} />}
      {!error && rows.length === 0 && !data?.failed && (
        <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description='No ontology mappings for this semantic model' />
      )}
      {rows.length > 0 && (
        <Table
          size='small'
          columns={columns}
          dataSource={rows}
          scroll={{ x: 640 }}
          pagination={{ showSizeChanger: true }}
        />
      )}
      {mappingOpen && (
        <MapOntologyFieldDialog
          model={{ metalake, catalog, schema, semanticModel }}
          definition={definition}
          mappings={data?.entries || []}
          onClose={() => setMappingOpen(false)}
          onSaved={() => {
            setMappingOpen(false)
            retry()
          }}
        />
      )}
    </section>
  )
}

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

import { Button, Empty, Flex, Select, Tag, Typography } from 'antd'
import { getConceptNeighborhood } from '@/lib/utils/ontology'

function EdgeLabel({ edge }) {
  const { relationship, direction, role } = edge
  const symbol = { outgoing: '→', incoming: '←', self: '↻', unary: '•' }[direction]

  return (
    <div className='rounded border border-borderColor px-2 py-1'>
      <Typography.Text type='secondary' className='text-xs'>
        <span aria-hidden='true'>{symbol} </span>
        <span className='sr-only'>{direction} relationship </span>
        {relationship.name}
        {role?.name ? ` · ${role.name}` : ''}
      </Typography.Text>
      {relationship.verbalizes?.map((label, index) => (
        <div key={index} className='break-words'>
          {label}
        </div>
      ))}
    </div>
  )
}

export default function OntologyGraph({ concepts, selected, onSelect }) {
  const { neighbors, local } = getConceptNeighborhood(concepts, selected)
  const items = [...neighbors].sort(([left], [right]) => left.localeCompare(right))
  const edgeKey = edge => JSON.stringify([edge.source, edge.relationship.name, edge.roleIndex])

  return (
    <section aria-label='Ontology relationship graph' className='min-w-0 rounded border border-borderColor p-4'>
      <Flex align='center' justify='space-between' wrap='wrap' gap={12} className='mb-4'>
        <Typography.Title level={4} className='!mb-0'>
          Relationship graph
        </Typography.Title>
        <Select
          aria-label='Focus concept'
          showSearch
          value={selected}
          onChange={onSelect}
          className='min-w-52'
          options={[...concepts.keys()].sort((a, b) => a.localeCompare(b)).map(name => ({ value: name, label: name }))}
        />
      </Flex>
      <div className='overflow-x-auto'>
        <div className='flex min-w-[26rem] items-center'>
          <Tag color='blue' className='m-0 max-w-[25%] whitespace-normal break-all px-2 py-1'>
            {selected}
          </Tag>
          {items.length > 0 && (
            <>
              <span aria-hidden='true' className='w-4 shrink-0 border-t border-textSecondary' />
              <ul className='m-0 min-w-0 flex-1 list-none p-0'>
                {items.map(([neighbor, edges], index) => (
                  <li key={neighbor} className='relative flex min-w-0 items-center gap-2 py-2 pl-4'>
                    {index > 0 && (
                      <span
                        aria-hidden='true'
                        className='absolute bottom-1/2 left-0 top-0 border-l border-textSecondary'
                      />
                    )}
                    {index < items.length - 1 && (
                      <span
                        aria-hidden='true'
                        className='absolute bottom-0 left-0 top-1/2 border-l border-textSecondary'
                      />
                    )}
                    <span aria-hidden='true' className='absolute left-0 top-1/2 w-4 border-t border-textSecondary' />
                    <div className='grid min-w-0 flex-1 gap-1'>
                      {edges.map(edge => (
                        <EdgeLabel key={edgeKey(edge)} edge={edge} />
                      ))}
                    </div>
                    <Button
                      size='small'
                      className='h-auto max-w-[32%] whitespace-normal break-all'
                      onClick={() => onSelect(neighbor)}
                    >
                      {neighbor}
                    </Button>
                  </li>
                ))}
              </ul>
            </>
          )}
        </div>
      </div>
      {local.length > 0 && (
        <div aria-label='Relationships on this concept' className='mt-4 grid gap-1'>
          {local.map(edge => (
            <EdgeLabel key={edgeKey(edge)} edge={edge} />
          ))}
        </div>
      )}
      {!items.length && !local.length && <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description='No relationships' />}
    </section>
  )
}

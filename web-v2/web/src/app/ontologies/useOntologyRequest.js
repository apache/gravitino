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

import { useEffect, useState } from 'react'
import { loadOntology, loadOntologyMapping } from '@/lib/api/ontologies'
import { indexConcepts } from '@/lib/utils/ontology'

export function useOntologyRequest(load) {
  const [attempt, setAttempt] = useState(0)
  const [result, setResult] = useState(null)
  useEffect(() => {
    const controller = new AbortController()
    load(controller.signal).then(
      data => {
        if (!controller.signal.aborted) setResult({ load, attempt, data })
      },
      error => {
        if (!controller.signal.aborted) setResult({ load, attempt, error })
      }
    )

    return () => controller.abort()
  }, [load, attempt])

  const current = result?.load === load && result.attempt === attempt

  return {
    data: current ? result.data : undefined,
    error: current ? result.error : undefined,
    loading: !current,
    retry: () => setAttempt(previous => previous + 1)
  }
}

export async function loadMappingDetails(response, signal) {
  const identifiers = response.identifiers || []
  const entries = []
  let failed = 0

  // The API returns identifiers only. Bound concurrent detail requests for large ontologies.
  for (let index = 0; index < identifiers.length; index += 6) {
    if (signal.aborted) break
    const batch = identifiers.slice(index, index + 6)
    const results = await Promise.allSettled(batch.map(identifier => loadOntologyMapping(identifier, signal)))
    results.forEach((result, offset) => {
      const mapping = result.status === 'fulfilled' && result.value?.ontologyMapping
      if (mapping) entries.push({ identifier: batch[offset], mapping })
      else failed++
    })
  }

  return { entries, failed }
}

export async function loadMappingConceptIndexes(metalake, entries, signal) {
  const names = [...new Set(entries.map(({ mapping }) => mapping.ontology))]
  const indexes = new Map()
  let failed = 0

  for (let index = 0; index < names.length; index += 6) {
    if (signal.aborted) break
    const batch = names.slice(index, index + 6)
    const results = await Promise.allSettled(batch.map(ontology => loadOntology({ metalake, ontology }, signal)))
    results.forEach((result, offset) => {
      const definition = result.status === 'fulfilled' && result.value?.ontology?.definition
      if (definition) indexes.set(batch[offset], indexConcepts(definition))
      else failed++
    })
  }

  return { indexes, failed }
}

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

import { useEffect, useRef, useState } from 'react'
import { Alert, Modal } from 'antd'
import { importOntology } from '@/lib/api/ontologies'
import { semanticModelErrorMessage } from '@/lib/utils/semanticModel'

export default function OntologyImportDialog({ metalake, onClose, onImported }) {
  const [file, setFile] = useState(null)
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(false)
  const pending = useRef(null)
  useEffect(() => () => pending.current?.abort(), [])

  const submit = async () => {
    if (!file || pending.current) return
    const controller = new AbortController()
    pending.current = controller
    setLoading(true)
    setError('')
    try {
      const document = await file.text()
      if (controller.signal.aborted) return
      if (!document.trim()) throw new Error('Select a file that contains an Ossie ontology.')
      const format = /\.json$/i.test(file.name) ? 'json' : 'yaml'
      const response = await importOntology({ metalake, document, format }, controller.signal)
      if (controller.signal.aborted) return
      if (!response?.ontology?.name) throw new Error('Import returned an empty response.')
      onImported(response.ontology.name)
    } catch (cause) {
      if (!controller.signal.aborted) setError(semanticModelErrorMessage(cause, 'Failed to import the ontology.'))
    } finally {
      if (!controller.signal.aborted) {
        pending.current = null
        setLoading(false)
      }
    }
  }

  return (
    <Modal
      open
      title='Import Ossie ontology'
      onCancel={onClose}
      onOk={submit}
      okText='Import'
      okButtonProps={{ disabled: !file }}
      cancelButtonProps={{ disabled: loading }}
      confirmLoading={loading}
      closable={!loading}
      maskClosable={!loading}
      keyboard={!loading}
    >
      <label className='mb-4 block'>
        <span className='mb-2 block'>Ossie file (.yaml, .yml, or .json)</span>
        <input
          type='file'
          accept='.yaml,.yml,.json'
          disabled={loading}
          onChange={event => {
            const candidate = event.target.files?.[0]
            const allowed = candidate && /\.(ya?ml|json)$/i.test(candidate.name)
            setFile(allowed ? candidate : null)
            setError(candidate && !allowed ? 'Select a .yaml, .yml, or .json file.' : '')
          }}
        />
      </label>
      {error && <Alert type='error' showIcon message='Import failed' description={error} />}
    </Modal>
  )
}

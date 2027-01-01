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
import { Alert, Form, Input, Modal, Select, Typography } from 'antd'
import {
  alterOntologyMapping,
  createOntologyMapping,
  listMappingsByModel,
  listOntologies,
  loadOntology,
  loadOntologyMapping
} from '@/lib/api/ontologies'
import {
  addFieldMapping,
  fieldExpression,
  modelFieldOptions,
  replaceDefinition,
  supportsFieldMapping
} from '@/lib/utils/ontologyEditing'
import { indexConcepts } from '@/lib/utils/ontology'
import { semanticModelErrorMessage } from '@/lib/utils/semanticModel'
import OntologyRequestAlert from '@/app/ontologies/OntologyRequestAlert'
import { loadMappingDetails, useOntologyRequest } from '@/app/ontologies/useOntologyRequest'
import useOntologyMutation from '@/app/ontologies/useOntologyMutation'

export default function MapOntologyFieldDialog({ model, definition, mappings, onClose, onSaved }) {
  const [form] = Form.useForm()
  const { metalake } = model
  const ontology = Form.useWatch('ontology', form)
  const field = Form.useWatch('field', form)
  const loadNames = useCallback(signal => listOntologies(metalake, signal), [metalake])
  const names = useOntologyRequest(loadNames)

  const loadDefinition = useCallback(
    signal => (ontology ? loadOntology({ metalake, ontology }, signal) : Promise.resolve(null)),
    [metalake, ontology]
  )
  const selected = useOntologyRequest(loadDefinition)
  const ontologyDefinition = selected.data?.ontology?.definition
  const concepts = useMemo(() => indexConcepts(ontologyDefinition || {}), [ontologyDefinition])
  const { submit, loading, error } = useOntologyMutation()

  const fieldOptions = modelFieldOptions(definition)

  const conceptOptions = [...concepts.keys()].map(name => ({
    value: name,
    label: name,
    disabled: !supportsFieldMapping(concepts, name)
  }))
  const knownMapping = mappings.find(entry => entry.mapping.ontology === ontology)

  const save = values =>
    submit(async signal => {
      if (!supportsFieldMapping(concepts, values.concept))
        throw new Error('Select a concept that can use one source field.')
      if (!fieldOptions.some(option => option.value === values.field))
        throw new Error('Select an available model field.')
      const expression = fieldExpression(values.field)

      // A model can have only one mapping to an ontology. Check for a mapping created since this picker opened.
      const current = knownMapping
        ? (await loadOntologyMapping(knownMapping.identifier, signal)).ontologyMapping
        : (await loadMappingDetails(await listMappingsByModel(model, signal), signal)).entries.find(
            entry => entry.mapping.ontology === values.ontology
          )?.mapping
      if (!current) {
        const mapping = {
          name: values.name?.trim(),
          ontology: values.ontology,
          definition: addFieldMapping({ conceptMappings: [] }, values.concept, expression)
        }
        if (!mapping.name) throw new Error('The existing mapping is unavailable. Reopen the field picker.')
        await createOntologyMapping({ model, mapping }, signal)

        return
      }
      if (current.ontology !== values.ontology)
        throw new Error('The selected mapping changed. Reopen the field picker.')
      const updated = addFieldMapping(current.definition, values.concept, expression)
      if (updated !== current.definition) {
        await alterOntologyMapping({ model, name: current.name, updates: replaceDefinition(updated) }, signal)
      }
    }, onSaved)

  return (
    <Modal
      open
      title='Map concept to field'
      onCancel={onClose}
      onOk={() => form.submit()}
      okText='Save mapping'
      okButtonProps={{ disabled: !ontologyDefinition || !fieldOptions.length }}
      confirmLoading={loading}
      cancelButtonProps={{ disabled: loading }}
      closable={!loading}
      maskClosable={!loading}
      keyboard={!loading}
    >
      <Form
        name='map-ontology-field'
        form={form}
        layout='vertical'
        disabled={loading}
        onValuesChange={changes => {
          if (Object.hasOwn(changes, 'ontology')) {
            form.setFieldsValue({ concept: undefined })
          }
        }}
        onFinish={save}
      >
        <Form.Item name='ontology' label='Ontology' rules={[{ required: true }]}>
          <Select
            aria-label='Ontology'
            showSearch
            loading={names.loading}
            notFoundContent={names.loading ? undefined : 'No ontologies available'}
            options={(names.data?.names || []).map(name => ({ value: name, label: name }))}
          />
        </Form.Item>
        {names.error && <OntologyRequestAlert error={names.error} retry={names.retry} />}
        {selected.error && <OntologyRequestAlert error={selected.error} retry={selected.retry} />}
        <Form.Item
          name='concept'
          label='Concept'
          rules={[{ required: true }]}
          extra='A single field can map to a value type or an entity with one value-type identifier.'
        >
          <Select
            aria-label='Concept'
            showSearch
            disabled={!ontologyDefinition}
            loading={!!ontology && selected.loading}
            options={conceptOptions}
          />
        </Form.Item>
        <Form.Item name='field' label='Semantic model field' rules={[{ required: true }]}>
          <Select aria-label='Semantic model field' showSearch optionFilterProp='label' options={fieldOptions} />
        </Form.Item>
        {field && (
          <Typography.Paragraph className='break-words'>
            Source expression <Typography.Text code>{fieldExpression(field)}</Typography.Text>
          </Typography.Paragraph>
        )}
        {ontology &&
          (knownMapping ? (
            <Typography.Paragraph>
              Existing mapping <Typography.Text strong>{knownMapping.mapping.name}</Typography.Text>
            </Typography.Paragraph>
          ) : (
            <Form.Item name='name' label='Mapping name' rules={[{ required: true, whitespace: true, max: 128 }]}>
              <Input />
            </Form.Item>
          ))}
      </Form>
      {error && (
        <Alert
          type='error'
          showIcon
          message='Could not save mapping'
          description={semanticModelErrorMessage(error, 'The mapping could not be saved.')}
        />
      )}
    </Modal>
  )
}

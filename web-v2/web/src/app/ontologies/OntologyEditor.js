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

import { Alert, Button, Flex, Form, Input, Modal, Select } from 'antd'
import { alterOntology, loadOntology } from '@/lib/api/ontologies'
import { mergeConceptEdit, ossieConceptNames, replaceDefinition, updateRelationship } from '@/lib/utils/ontologyEditing'
import { semanticModelErrorMessage } from '@/lib/utils/semanticModel'
import useOntologyMutation from './useOntologyMutation'

const requiredName = [{ required: true, whitespace: true, message: 'Enter a name.' }]
const options = names => names.map(name => ({ value: name, label: name }))

function RuleFields() {
  return (
    <>
      <Form.Item name='derivedBy' label='Derivation rules'>
        <Select mode='tags' placeholder='Enter a rule and press Enter' />
      </Form.Item>
      <Form.Item name='requires' label='Requirements'>
        <Select mode='tags' placeholder='Enter a rule and press Enter' />
      </Form.Item>
      <Form.Item name='iri' label='IRI'>
        <Input />
      </Form.Item>
    </>
  )
}

function RelationshipFields({ concepts }) {
  return (
    <>
      <Form.Item name='name' label='Relationship name' rules={requiredName}>
        <Input />
      </Form.Item>
      <Form.Item
        name='verbalizes'
        label='Verbalizations'
        rules={[{ required: true, type: 'array', min: 1, message: 'Enter at least one verbalization.' }]}
      >
        <Select aria-label='Verbalizations' mode='tags' placeholder='Enter a verbalization and press Enter' />
      </Form.Item>
      <Form.Item name='multiplicity' label='Multiplicity'>
        <Select allowClear options={options(['ManyToOne', 'OneToOne'])} />
      </Form.Item>
      <Form.List name='roles'>
        {(fields, { add, remove }) => (
          <fieldset className='mb-4 rounded border border-borderColor p-3'>
            <legend className='w-auto px-1'>Roles</legend>
            {fields.map((field, index) => (
              <Flex key={field.key} align='start' gap={8}>
                <Form.Item
                  name={[field.name, 'concept']}
                  label={`Role ${index + 1} concept`}
                  rules={[{ required: true, message: 'Select a concept.' }]}
                  className='min-w-0 flex-1'
                >
                  <Select showSearch aria-label={`Role ${index + 1} concept`} options={concepts} />
                </Form.Item>
                <Form.Item name={[field.name, 'name']} label='Role name' className='min-w-0 flex-1'>
                  <Input />
                </Form.Item>
                <Button className='mt-8' aria-label={`Remove role ${index + 1}`} onClick={() => remove(field.name)}>
                  Remove
                </Button>
              </Flex>
            ))}
            <Button onClick={() => add({})}>Add role</Button>
          </fieldset>
        )}
      </Form.List>
    </>
  )
}

function ConceptFields({ concepts, original }) {
  return (
    <>
      <Form.Item name='concept' label='Concept name' rules={requiredName}>
        <Input />
      </Form.Item>
      <Form.Item name='type' label='Concept type' rules={[{ required: true }]}>
        <Select aria-label='Concept type' options={options(['EntityType', 'ValueType'])} />
      </Form.Item>
      <Form.Item name='extends' label='Extends'>
        <Select mode='multiple' options={concepts.filter(option => option.value !== original?.concept)} />
      </Form.Item>
      <Form.Item name='identifyBy' label='Identifying relationships'>
        <Select mode='tags' options={options((original?.relationships || []).map(item => item.name))} />
      </Form.Item>
    </>
  )
}

export default function OntologyEditor({ metalake, ontology, definition, edit, onClose, onSaved }) {
  const [form] = Form.useForm()
  const { submit, loading, error } = useOntologyMutation()
  const { concept, relationship } = edit
  const editsRelationship = edit.kind === 'relationship'
  const original = editsRelationship ? relationship : concept
  const conceptOptions = options([...ossieConceptNames, ...definition.ontology.map(item => item.concept)])
  const errorCode = error?.response?.status
  const errorBody = error?.response?.data
  const blocked = errorCode === 409 && (errorBody?.error?.type || errorBody?.type) === 'OntologyInUseException'

  const save = values =>
    submit(async signal => {
      const nameField = editsRelationship ? 'name' : 'concept'

      const changes = {
        ...values,
        [nameField]: original?.[nameField] === values[nameField] ? values[nameField] : values[nameField].trim(),
        iri: values.iri || undefined
      }
      if (editsRelationship && values.roles) {
        changes.roles = form
          .getFieldValue('roles')
          .map(({ name, ...role }) => (name?.trim() ? { ...role, name } : role))
      }

      // Preserve annotations and other fields outside this form.
      const next = Object.fromEntries(
        Object.entries({ ...original, ...changes }).filter(([, value]) => value !== undefined)
      )
      const edited = editsRelationship ? updateRelationship(concept, relationship, next) : next
      const { ontology: latest } = await loadOntology({ metalake, ontology }, signal)
      const updated = mergeConceptEdit(latest.definition, concept, edited)
      if (updated !== latest.definition) {
        await alterOntology({ metalake, ontology, updates: replaceDefinition(updated) }, signal)
      }

      return edited.concept
    }, onSaved)

  return (
    <Modal
      open
      title={`${original ? 'Edit' : 'Add'} ${edit.kind}`}
      onCancel={onClose}
      onOk={() => form.submit()}
      okText='Save'
      confirmLoading={loading}
      cancelButtonProps={{ disabled: loading }}
      closable={!loading}
      maskClosable={!loading}
      keyboard={!loading}
      styles={{ body: { maxHeight: '65vh', overflowY: 'auto' } }}
    >
      <Form
        name='ontology-editor'
        form={form}
        layout='vertical'
        initialValues={original || (editsRelationship ? {} : { type: 'EntityType' })}
        disabled={loading}
        onFinish={save}
        scrollToFirstError
      >
        {editsRelationship ? (
          <RelationshipFields concepts={conceptOptions} />
        ) : (
          <ConceptFields concepts={conceptOptions} original={concept} />
        )}
        <Form.Item name='description' label='Description'>
          <Input.TextArea rows={2} />
        </Form.Item>
        <RuleFields />
      </Form>
      {error && (
        <Alert
          type='error'
          showIcon
          message={blocked ? 'Ontology change blocked by live mappings' : 'Could not save changes'}
          description={
            <span className='whitespace-pre-wrap break-words'>
              {semanticModelErrorMessage(error, 'The ontology could not be saved.')}
            </span>
          }
        />
      )}
    </Modal>
  )
}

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

/**
 * CreateTableDialog component
 *
 * A dialog component for creating and editing tables in a metalake catalog.
 *
 * Features:
 * - Create new tables or edit existing ones
 * - Configure table name, comment and properties
 * - Add/edit/remove table columns with name, type, nullable, and comment fields
 * - Add/edit/remove custom table properties
 * - Form validation using yup schema
 * - Responsive dialog layout
 *
 * Props:
 * @param {boolean} open - Controls dialog visibility
 * @param {function} setOpen - Function to update dialog visibility
 * @param {string} type - Dialog mode: 'create' or 'edit'
 * @param {object} data - Table data for edit mode
 */

'use client'

// Import required React hooks
import { useState, forwardRef, useEffect, Fragment, useRef, useMemo, useCallback } from 'react'

// Import Material UI components
import {
  Box,
  Grid,
  Button,
  Dialog,
  TextField,
  Typography,
  DialogContent,
  DialogActions,
  IconButton,
  Fade,
  FormControl,
  FormHelperText,
  Switch,
  Table,
  TableBody,
  TableCell,
  TableContainer,
  TableHead,
  TableRow,
  Paper,
  Select,
  MenuItem
} from '@mui/material'

// Import custom components
import Icon from '@/components/Icon'

// Import Redux hooks and actions
import { useAppDispatch, useAppSelector } from '@/lib/hooks/useStore'
import { createTable, updateTable } from '@/lib/store/metalakes'

// Import form validation libraries
import * as yup from 'yup'
import { useForm, Controller } from 'react-hook-form'
import { yupResolver } from '@hookform/resolvers/yup'

// Import utility functions and constants
import { groupBy } from 'lodash-es'
import { genUpdates } from '@/lib/utils'
import { formatColumnType, isCharacterTypeObject, preserveCharacterMetadata } from '@/lib/utils/columnType'
import { nameRegex, nameRegexDesc, keyRegex } from '@/lib/utils/regex'
import { useSearchParams } from 'next/navigation'
import { getRelationalColumnType, getParameterizedColumnType, getRelationalTablePropInfo } from '@/lib/utils/initial'
import { getCatalogDetailsApi } from '@/lib/api/catalogs'
import { getSchemaDetailsApi } from '@/lib/api/schemas'
import { to } from '@/lib/utils'

// Default form values
const defaultFormValues = {
  name: '',
  comment: '',
  columns: [],
  propItems: []
}

// Form validation schema
const schema = yup.object().shape({
  name: yup.string().required().matches(nameRegex, nameRegexDesc),
  columns: yup.array().of(
    yup.object().shape({
      name: yup.string().required(),
      type: yup
        .mixed()
        .test(
          'is-string-or-object',
          'type must be a string or an object',
          value => typeof value === 'string' || typeof value === 'object'
        )
        .required(),
      nullable: yup.boolean(),
      comment: yup.string()
    })
  ),
  propItems: yup.array().of(
    yup.object().shape({
      required: yup.boolean(),
      key: yup.string().trim().required(),
      value: yup
        .string()
        .trim()
        .when('required', {
          is: true,
          then: schema => schema.required('Value is required for this property')
        })
    })
  )
})

// Dialog transition component
const Transition = forwardRef(function Transition(props, ref) {
  return <Fade ref={ref} {...props} />
})

/**
 * Main CreateTableDialog component
 * Handles creation and editing of tables with columns and properties
 */
const CreateTableDialog = props => {
  // Destructure props
  const { open, setOpen, type = 'create', data = {} } = props

  // Get URL parameters
  const searchParams = useSearchParams()
  const metalake = searchParams.get('metalake')
  const catalog = searchParams.get('catalog')
  const catalogType = searchParams.get('type')
  const schemaName = searchParams.get('schema')

  const store = useAppSelector(state => state.metalakes)
  const currentCatalog = store.catalogs.find(ca => ca.name === catalog)
  const provider = currentCatalog?.provider
  const columnTypes = useMemo(() => getRelationalColumnType(provider), [provider])
  const propInfo = useMemo(() => getRelationalTablePropInfo(provider), [provider])

  // Cache for location requirement check to avoid duplicate API calls
  const locationCheckCache = useRef({
    key: null,
    isLocationRequired: false
  })

  const [innerProps, setInnerProps] = useState([])
  const [tableColumns, setTableColumns] = useState([{ name: '', type: '', nullable: true, comment: '' }])
  const [initialTableData, setInitialTableData] = useState()
  const [selectedColumnIndex, setSelectedColumnIndex] = useState(null)
  const dispatch = useAppDispatch()

  // Initialize form with react-hook-form
  const {
    control,
    reset,
    setValue,
    getValues,
    handleSubmit,
    trigger,
    formState: { errors }
  } = useForm({
    defaultValues: defaultFormValues,
    mode: 'all',
    resolver: yupResolver(schema)
  })

  /**
   * Handle changes to property form fields
   * Validates keys and checks for duplicates
   */
  const handlePropertyChange = ({ index, event }) => {
    let updatedProps = [...innerProps]
    updatedProps[index][event.target.name] = event.target.value

    if (event.target.name === 'key') {
      const isInvalidKey = !keyRegex.test(event.target.value)
      updatedProps[index].invalid = isInvalidKey
    }

    const nonEmptyKeys = updatedProps.filter(item => item.key.trim() !== '')
    const groupedKeys = groupBy(nonEmptyKeys, 'key')
    const hasDuplicateKeys = Object.keys(groupedKeys).some(key => groupedKeys[key].length > 1)

    if (hasDuplicateKeys) {
      updatedProps[index].hasDuplicateKey = hasDuplicateKeys
    } else {
      updatedProps.forEach(item => (item.hasDuplicateKey = false))
    }

    const isReserved = propInfo.reserved?.includes(updatedProps[index].key) || false
    updatedProps[index].isReserved = isReserved

    setInnerProps(updatedProps)
    setValue('propItems', updatedProps)
  }

  /**
   * Handle changes to column fields
   */
  const handleColumnChange = ({ index, field, value }) => {
    let updatedColumns = [...tableColumns]
    updatedColumns[index][field] = value

    if (field === 'name') {
      const nonEmptyNames = updatedColumns.filter(col => col.name.trim() !== '')
      const groupedNames = groupBy(nonEmptyNames, 'name')
      const hasDuplicateNames = Object.keys(groupedNames).some(name => groupedNames[name].length > 1)

      if (hasDuplicateNames) {
        updatedColumns[index].hasDuplicateName = hasDuplicateNames
      } else {
        updatedColumns.forEach(col => (col.hasDuplicateName = false))
      }
    }

    // reset type suffix and param errors
    if (field === 'type') {
      updatedColumns[index].typeSuffix = ''
      updatedColumns[index].paramErrors = ''

      if (getParameterizedColumnType(value)) {
        updatedColumns[index].paramValues = []
      }
    }

    setTableColumns(updatedColumns)
    setValue('columns', updatedColumns)
  }

  const transformParamValues = index => {
    let updatedColumns = [...tableColumns]

    const validateParams = getParameterizedColumnType(updatedColumns[index].type)?.validateParams
    const paramValues = updatedColumns[index].paramValues.filter(param => param !== undefined).map(Number)
    const validateResult = validateParams(paramValues)

    if (validateResult.valid) {
      updatedColumns[index].typeSuffix = `(${paramValues.join(',')})`
      updatedColumns[index].paramErrors = ''
    } else {
      updatedColumns[index].paramErrors = validateResult.message
    }

    updatedColumns[index].paramValues = undefined
    setTableColumns(updatedColumns)
    setValue('columns', updatedColumns)
  }

  /**
   * Add a new empty column
   */
  const addColumn = () => {
    const newColumn = { name: '', type: '', nullable: true, comment: '' }
    setTableColumns([...tableColumns, newColumn])
    setValue('columns', [...tableColumns, newColumn])
  }

  /**
   * Remove a column at specified index
   */
  const removeColumn = index => {
    let updatedColumns = [...tableColumns]
    updatedColumns.splice(index, 1)
    setTableColumns(updatedColumns)
    setValue('columns', updatedColumns)
  }

  /**
   * Add a new property field
   * Checks for duplicate keys before adding
   */
  const addProperty = () => {
    const hasError = innerProps.some(prop => prop.hasDuplicateKey || prop.isReserved || prop.invalid)
    if (hasError) {
      return
    }

    const newProperty = { key: '', value: '', required: false }

    setInnerProps([...innerProps, newProperty])
    setValue('propItems', [...innerProps, newProperty])
  }

  /**
   * Remove a property field at specified index
   */
  const removeProperty = index => {
    let updatedProps = [...innerProps]
    updatedProps.splice(index, 1)
    setInnerProps(updatedProps)
    setValue('propItems', updatedProps)
  }

  /**
   * Handle dialog close
   * Resets form and clears state
   */
  const handleDialogClose = () => {
    reset()
    setInnerProps([])
    setTableColumns([{ name: '', type: '', nullable: true, comment: '' }])
    setValue('propItems', [])
    setValue('columns', [])
    setOpen(false)
  }

  /**
   * Handle form submission
   */
  const handleFormSubmit = e => {
    e.preventDefault()

    return handleSubmit(submitForm(getValues()), handleValidationError)
  }

  /**
   * Process form submission
   * Validates data and dispatches create/update actions
   */
  const submitForm = formData => {
    const hasErrorProperties = innerProps.some(prop => prop.hasDuplicateKey || prop.isReserved || prop.invalid)

    const hasRequiredEmptyProperties = innerProps.some(prop => prop.required && !prop.value?.trim())

    const hasDuplicateColumnNames = tableColumns
      .filter(col => col.name.trim() !== '')
      .some(
        (col, index, filteredCols) =>
          filteredCols.findIndex(otherCol => otherCol !== col && otherCol.name.trim() === col.name.trim()) !== -1
      )

    const hasInvalidColumnTypes = tableColumns.some(col => col.paramErrors)

    if (hasErrorProperties || hasDuplicateColumnNames || hasInvalidColumnTypes || hasRequiredEmptyProperties) {
      return
    }

    trigger()

    schema
      .validate(formData)
      .then(() => {
        const properties = innerProps.reduce((acc, item) => {
          acc[item.key] = item.value

          return acc
        }, {})

        const tableData = {
          name: formData.name,
          comment: formData.comment,

          // remove redundant fields
          columns: formData.columns.map(({ hasDuplicateName, paramErrors, typeSuffix, ...rest }) => {
            const originalType = initialTableData?.columns.find(column => column.uniqueId === rest.uniqueId)?.type
            const editedType = typeof rest.type === 'string' ? rest.type + (typeSuffix || '') : rest.type
            return {
              ...rest,
              type: preserveCharacterMetadata(originalType, editedType)
            }
          }),
          properties
        }

        if (type === 'create') {
          dispatch(createTable({ data: tableData, metalake, catalog, type: catalogType, schema: schemaName })).then(
            res => {
              if (!res.payload?.err) {
                handleDialogClose()
              }
            }
          )
        } else {
          const updates = genUpdates(initialTableData, tableData)

          if (updates.length !== 0) {
            dispatch(
              updateTable({
                metalake,
                catalog,
                type: catalogType,
                schema: schemaName,
                table: initialTableData.name,
                data: { updates }
              })
            ).then(res => {
              if (!res.payload?.err) {
                handleDialogClose()
              }
            })
          }
        }
      })
      .catch(err => {
        console.error('Validation error:', err)
      })
  }

  /**
   * Handle form validation errors
   */
  const handleValidationError = errors => {
    console.error('Form validation errors:', errors)
  }

  /**
   * Check if location is required for lakehouse-generic tables
   * Uses caching to avoid duplicate API calls
   */
  const checkLocationRequired = useCallback(async () => {
    const cacheKey = `${metalake}-${catalog}-${schemaName}`

    // Return cached result if available
    if (locationCheckCache.current.key === cacheKey) {
      return locationCheckCache.current.isLocationRequired
    }

    let isLocationRequired = false

    // Check catalog properties for location
    const [catalogErr, catalogRes] = await to(getCatalogDetailsApi({ metalake, catalog }))
    if (catalogErr) {
      console.error('Error fetching catalog details:', catalogErr)

      // If catalog fetch fails, we can't determine location requirement, default to not required
      return false
    }
    const catalogLocation = catalogRes?.catalog?.properties?.location

    // If catalog has location, no need to check schema
    if (catalogLocation) {
      locationCheckCache.current = {
        key: cacheKey,
        isLocationRequired: false
      }

      return false
    }

    // Check schema properties for location
    const [schemaErr, schemaRes] = await to(getSchemaDetailsApi({ metalake, catalog, schema: schemaName }))
    if (schemaErr) {
      console.error('Error fetching schema details:', schemaErr)

      // If schema fetch fails but catalog has no location, be safe and require location
      isLocationRequired = true
    } else {
      const schemaLocation = schemaRes?.schema?.properties?.location

      // Location is required if not set in both catalog and schema
      isLocationRequired = !schemaLocation
    }

    // Cache the result
    locationCheckCache.current = {
      key: cacheKey,
      isLocationRequired
    }

    return isLocationRequired
  }, [metalake, catalog, schemaName])

  /**
   * Effect to initialize default properties when creating a new table
   * For lakehouse-generic, checks if location is set in catalog or schema
   */
  useEffect(() => {
    // Only run when dialog opens for create mode
    if (!open || type !== 'create') {
      return
    }

    // Skip if no default props configured
    if (!propInfo.defaultProps || propInfo.defaultProps.length === 0) {
      return
    }

    const initDefaultProps = async () => {
      let isLocationRequired = false

      // For lakehouse-generic, check if location is set in catalog or schema
      if (provider === 'lakehouse-generic') {
        isLocationRequired = await checkLocationRequired()
      }

      const defaultPropertyItems = propInfo.defaultProps.map(prop => ({
        key: prop.key,
        value: prop.value || '',
        required: prop.key === 'location' ? isLocationRequired : prop.required || false,
        description: prop.description || '',
        disabled: prop.disabled || false
      }))
      setInnerProps(defaultPropertyItems)
      setValue('propItems', defaultPropertyItems)
    }

    initDefaultProps()
  }, [open, type, propInfo, setValue, provider, checkLocationRequired])

  /**
   * Effect to populate form when editing existing table
   */
  useEffect(() => {
    if (open && JSON.stringify(data) !== '{}') {
      const { properties = {}, columns = [] } = data

      const originalColumns = columns.map(column => ({ ...column, uniqueId: column.name }))
      setInitialTableData({ ...data, columns: originalColumns })
      setValue('name', data.name)
      setValue('comment', data.comment)

      const columnsData = originalColumns.map(column => {
        const editorType = isCharacterTypeObject(column.type) ? formatColumnType(column.type) : column.type
        const match = typeof editorType === 'string' && editorType.match(/^(\w+)(\([\d,]+\))$/)

        return match ? { ...column, type: match[1], typeSuffix: match[2] } : { ...column, type: editorType }
      })

      setTableColumns(columnsData)
      setValue('columns', columnsData)

      const propertyItems = Object.entries(properties).map(([key, value]) => {
        return {
          key,
          value,
          disabled: propInfo.reserved?.includes(key) || propInfo.immutable?.includes(key)
        }
      })

      setInnerProps(propertyItems)
      setValue('propItems', propertyItems)
    }
  }, [open, data, setValue, type, propInfo])

  // Handle click outside of table rows
  useEffect(() => {
    const handleClickOutside = e => {
      const selectElements = document.querySelectorAll('[role="listbox"]')
      const isClickInsideSelect = Array.from(selectElements).some(el => el.contains(e.target))
      if (isClickInsideSelect) {
        return
      }

      const isClickInsideTableCell = e.target.closest('td')
      if (isClickInsideTableCell) {
        return
      }

      setSelectedColumnIndex(null)
    }

    document.addEventListener('click', handleClickOutside)

    return () => document.removeEventListener('click', handleClickOutside)
  }, [])

  return (
    <Dialog
      fullWidth
      maxWidth='lg'
      scroll='body'
      TransitionComponent={Transition}
      open={open}
      onClose={handleDialogClose}
    >
      <form onSubmit={e => handleFormSubmit(e)}>
        <DialogContent
          sx={{
            position: 'relative',
            pb: theme => `${theme.spacing(8)} !important`,
            px: theme => [`${theme.spacing(5)} !important`, `${theme.spacing(15)} !important`],
            pt: theme => [`${theme.spacing(8)} !important`, `${theme.spacing(12.5)} !important`]
          }}
        >
          <IconButton
            size='small'
            onClick={() => handleDialogClose()}
            sx={{ position: 'absolute', right: '1rem', top: '1rem' }}
          >
            <Icon icon='bx:x' />
          </IconButton>
          <Box sx={{ mb: 8, textAlign: 'center' }}>
            <Typography variant='h5' sx={{ mb: 3 }}>
              {type === 'create' ? 'Create' : 'Edit'} Table
            </Typography>
          </Box>

          <Grid container spacing={6}>
            <Grid item xs={12}>
              <FormControl fullWidth>
                <Controller
                  name='name'
                  control={control}
                  rules={{ required: true }}
                  render={({ field: { value, onChange } }) => (
                    <TextField
                      value={value}
                      label='Name'
                      onChange={onChange}
                      placeholder=''
                      error={Boolean(errors.name)}
                      data-refer='table-name-field'
                    />
                  )}
                />
                {errors.name && <FormHelperText sx={{ color: 'error.main' }}>{errors.name.message}</FormHelperText>}
              </FormControl>
            </Grid>

            <Grid item xs={12}>
              <FormControl fullWidth>
                <Controller
                  name='comment'
                  control={control}
                  rules={{ required: false }}
                  render={({ field: { value, onChange } }) => (
                    <TextField
                      value={value}
                      label='Comment'
                      multiline
                      rows={2}
                      onChange={onChange}
                      placeholder=''
                      error={Boolean(errors.comment)}
                      data-refer='table-comment-field'
                    />
                  )}
                />
              </FormControl>
            </Grid>

            <Grid item xs={12} data-refer='table-columns-layout'>
              <Typography sx={{ mb: 2 }} variant='body2'>
                Columns
              </Typography>
              <TableContainer component={Paper} sx={{ maxHeight: 440 }}>
                <Table stickyHeader>
                  <TableHead>
                    <TableRow>
                      <TableCell sx={{ minWidth: 100, width: 200 }}>Name</TableCell>
                      <TableCell sx={{ minWidth: 100 }}>Type</TableCell>
                      <TableCell sx={{ minWidth: 100 }}>Nullable</TableCell>
                      <TableCell sx={{ minWidth: 200, width: 550 }}>Comment</TableCell>
                      <TableCell sx={{ minWidth: 50 }}>Action</TableCell>
                    </TableRow>
                  </TableHead>
                  <TableBody>
                    {tableColumns.map((column, index) => (
                      <TableRow key={index}>
                        <TableCell sx={{ verticalAlign: 'top' }}>
                          <FormControl fullWidth>
                            <TextField
                              size='small'
                              fullWidth
                              value={column.name}
                              onChange={e => handleColumnChange({ index, field: 'name', value: e.target.value })}
                              error={!column.name.trim() || column.hasDuplicateName}
                              data-refer={`column-name-${index}`}
                            />
                            {column.hasDuplicateName && (
                              <FormHelperText className={'twc-text-error-main'}>Name already exists</FormHelperText>
                            )}
                            {!column.name.trim() && (
                              <FormHelperText className={'twc-text-error-main'}>Name is required</FormHelperText>
                            )}
                          </FormControl>
                        </TableCell>
                        <TableCell sx={{ verticalAlign: 'top' }} onClick={() => setSelectedColumnIndex(index)}>
                          <FormControl fullWidth>
                            <Box sx={{ display: 'flex', gap: 1 }}>
                              <Box sx={{ minWidth: 120 }}>
                                {typeof column.type === 'string' ? (
                                  <>
                                    <Select
                                      size='small'
                                      fullWidth
                                      value={column.type}
                                      onChange={e =>
                                        handleColumnChange({ index, field: 'type', value: e.target.value })
                                      }
                                      error={!column.type.trim() || column.paramErrors}
                                      labelId='select-column-type'
                                      data-refer={`column-type-${index}`}
                                      renderValue={selected => <Box>{`${selected}${column.typeSuffix || ''}`}</Box>}
                                    >
                                      {columnTypes.map(type => (
                                        <MenuItem key={type} value={type}>
                                          {type}
                                        </MenuItem>
                                      ))}
                                    </Select>
                                    {!column.type.trim() && (
                                      <FormHelperText className={'twc-text-error-main'}>
                                        Type is required
                                      </FormHelperText>
                                    )}
                                    {column.paramErrors && (
                                      <FormHelperText className={'twc-text-error-main'}>
                                        {column.paramErrors}
                                      </FormHelperText>
                                    )}
                                  </>
                                ) : (
                                  <Select
                                    size='small'
                                    fullWidth
                                    value={column.type.type}
                                    disabled
                                    sx={{
                                      '.MuiSelect-icon': {
                                        display: 'none'
                                      }
                                    }}
                                  >
                                    <MenuItem value={column.type.type}>{column.type.type}</MenuItem>
                                  </Select>
                                )}
                              </Box>
                              {selectedColumnIndex === index &&
                                column.type &&
                                (() => {
                                  // Process typeSuffix before mapping
                                  if (column.typeSuffix && !column.paramValues) {
                                    const paramStr = column.typeSuffix.slice(1, -1) // Remove parentheses
                                    const values = paramStr.split(',').map(v => v.trim())
                                    handleColumnChange({
                                      index,
                                      field: 'paramValues',
                                      value: values
                                    })
                                  }

                                  return getParameterizedColumnType(column.type)?.params?.map((param, paramIndex) => (
                                    <TextField
                                      key={paramIndex}
                                      size='small'
                                      type='number'
                                      sx={{ minWidth: 60 }}
                                      value={column.paramValues?.[paramIndex] || ''}
                                      onChange={e => {
                                        const newParamValues = [...(column.paramValues || [])]
                                        newParamValues[paramIndex] = e.target.value
                                        handleColumnChange({ index, field: 'paramValues', value: newParamValues })
                                      }}
                                      placeholder={`${param}`}
                                      data-refer={`column-param-${index}-${paramIndex}`}
                                      inputProps={{ min: 0 }}
                                    />
                                  ))
                                })()}
                              {selectedColumnIndex !== index &&
                                getParameterizedColumnType(column.type)?.params &&
                                column.paramValues &&
                                transformParamValues(index)}
                            </Box>
                          </FormControl>
                        </TableCell>
                        <TableCell sx={{ verticalAlign: 'top' }}>
                          <Switch
                            checked={column.nullable || false}
                            onChange={e => handleColumnChange({ index, field: 'nullable', value: e.target.checked })}
                            data-refer={`column-nullable-${index}`}
                          />
                        </TableCell>
                        <TableCell sx={{ verticalAlign: 'top' }}>
                          <TextField
                            size='small'
                            fullWidth
                            value={column.comment}
                            onChange={e => handleColumnChange({ index, field: 'comment', value: e.target.value })}
                            data-refer={`column-comment-${index}`}
                          />
                        </TableCell>
                        <TableCell sx={{ verticalAlign: 'top' }}>
                          {tableColumns.length > 1 && (
                            <IconButton onClick={() => removeColumn(index)}>
                              <Icon icon='mdi:minus-circle-outline' />
                            </IconButton>
                          )}
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </TableContainer>
            </Grid>

            <Grid item xs={12}>
              <Button
                size='small'
                onClick={addColumn}
                variant='outlined'
                startIcon={<Icon icon='mdi:plus-circle-outline' />}
                data-refer='add-table-column'
              >
                Add Column
              </Button>
            </Grid>

            <Grid item xs={12} data-refer='table-props-layout'>
              {(propInfo.allowAdd || innerProps.length > 0) && (
                <Typography sx={{ mb: 2 }} variant='body2'>
                  Properties
                </Typography>
              )}
              {innerProps.map((item, index) => {
                return (
                  <Fragment key={index}>
                    <Grid item xs={12} sx={{ '& + &': { mt: 2 } }}>
                      <FormControl fullWidth>
                        <Box>
                          <Box
                            sx={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}
                            data-refer={`table-props-${index}`}
                          >
                            <Box sx={{ width: '30%' }}>
                              <TextField
                                sx={{ width: '95%' }}
                                size='small'
                                name='key'
                                label='Key'
                                value={item.key}
                                disabled={item.disabled}
                                onChange={event => handlePropertyChange({ index, event })}
                                error={item.hasDuplicateKey || item.isReserved || item.invalid || !item.key.trim()}
                                data-refer={`props-key-${index}`}
                              />
                            </Box>
                            <Box sx={{ width: '65%' }}>
                              <TextField
                                sx={{ width: '95%' }}
                                size='small'
                                name='value'
                                label='Value'
                                error={item.required && !item.value?.trim()}
                                value={item.value}
                                disabled={item.disabled}
                                onChange={event => handlePropertyChange({ index, event })}
                                data-refer={`props-value-${index}`}
                                data-prev-refer={`props-${item.key}`}
                              />
                            </Box>

                            {!item.disabled && (propInfo.allowDelete || type === 'create') ? (
                              <Box sx={{ minWidth: 40 }}>
                                <IconButton onClick={() => removeProperty(index)}>
                                  <Icon icon='mdi:minus-circle-outline' />
                                </IconButton>
                              </Box>
                            ) : (
                              <Box sx={{ minWidth: 40 }}></Box>
                            )}
                          </Box>
                        </Box>
                        <FormHelperText
                          sx={{
                            color: item.required && !item.value?.trim() ? 'error.main' : 'text.main',
                            maxWidth: 'calc(100% - 40px)'
                          }}
                        >
                          {item.required && !item.value?.trim()
                            ? `${item.description ? item.description + ' ' : ''}(Required)`
                            : item.description}
                        </FormHelperText>
                        {item.hasDuplicateKey && (
                          <FormHelperText className={'twc-text-error-main'}>Key already exists</FormHelperText>
                        )}
                        {item.isReserved && (
                          <FormHelperText className={'twc-text-error-main'}>Key is reserved</FormHelperText>
                        )}
                        {item.key && item.invalid && (
                          <FormHelperText className={'twc-text-error-main'}>
                            Valid key must starts with a letter/underscore, followed by alphanumeric characters,
                            underscores, hyphens, or dots.
                          </FormHelperText>
                        )}
                        {!item.key.trim() && (
                          <FormHelperText className={'twc-text-error-main'}>Key is required</FormHelperText>
                        )}
                      </FormControl>
                    </Grid>
                  </Fragment>
                )
              })}
            </Grid>

            <Grid item xs={12}>
              {propInfo.allowAdd && (
                <Button
                  size='small'
                  onClick={addProperty}
                  variant='outlined'
                  startIcon={<Icon icon='mdi:plus-circle-outline' />}
                  data-refer='add-table-props'
                >
                  Add Property
                </Button>
              )}
            </Grid>
          </Grid>
        </DialogContent>
        <DialogActions
          sx={{
            justifyContent: 'center',
            px: theme => [`${theme.spacing(5)} !important`, `${theme.spacing(15)} !important`],
            pb: theme => [`${theme.spacing(5)} !important`, `${theme.spacing(12.5)} !important`]
          }}
        >
          <Button variant='contained' sx={{ mr: 1 }} type='submit' data-refer='handle-submit-table'>
            {type === 'create' ? 'Create' : 'Update'}
          </Button>
          <Button variant='outlined' onClick={handleDialogClose}>
            Cancel
          </Button>
        </DialogActions>
      </form>
    </Dialog>
  )
}

export default CreateTableDialog

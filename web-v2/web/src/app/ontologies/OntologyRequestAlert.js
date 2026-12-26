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

import { Alert, Button } from 'antd'
import { semanticModelErrorMessage } from '@/lib/utils/semanticModel'

export default function OntologyRequestAlert({ error, failed = 0, retry }) {
  return (
    <Alert
      type={error ? 'error' : 'warning'}
      showIcon
      className='my-3'
      message={error ? 'Unable to load data' : `${failed} ${failed === 1 ? 'mapping' : 'mappings'} could not be loaded`}
      description={error ? semanticModelErrorMessage(error, 'Try again to reload the data.') : undefined}
      action={
        <Button size='small' onClick={retry}>
          Retry
        </Button>
      }
    />
  )
}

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
package org.apache.gravitino;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestMetadataObjects {

  /** A topic leaf can contain dots without adding another namespace level. */
  @Test
  public void testDottedTopicObject() {
    MetadataObject.Type type = MetadataObject.Type.TOPIC;
    MetadataObject topic = MetadataObjects.parse("catalog.schema.orders.created.v1", type);
    Assertions.assertEquals("orders.created.v1", topic.name());
    Assertions.assertEquals("catalog.schema", topic.parent());
    Assertions.assertEquals(MetadataObjects.of("catalog.schema", "orders.created.v1", type), topic);
    Assertions.assertEquals(
        MetadataObjects.parse("catalog.schema", MetadataObject.Type.SCHEMA),
        MetadataObjects.parent(topic));
    for (String invalid :
        new String[] {
          "catalog.schema",
          "catalog..topic",
          "catalog.schema.a.*",
          "catalog.schema.",
          "catalog.schema..",
          "catalog.schema..."
        }) {
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> MetadataObjects.parse(invalid, type));
    }
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> MetadataObjects.of("cat.bad.schema", "topic", type));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("catalog.schema.orders.created", MetadataObject.Type.TABLE));
  }

  @Test
  public void testColumnObject() {
    MetadataObject columnObject =
        MetadataObjects.of("catalog.schema.table", "c1", MetadataObject.Type.COLUMN);
    Assertions.assertEquals("catalog.schema.table", columnObject.parent());
    Assertions.assertEquals("c1", columnObject.name());
    Assertions.assertEquals(MetadataObject.Type.COLUMN, columnObject.type());
    Assertions.assertEquals("catalog.schema.table.c1", columnObject.fullName());

    MetadataObject columnObject2 =
        MetadataObjects.of(
            Lists.newArrayList("catalog", "schema", "table", "c2"), MetadataObject.Type.COLUMN);
    Assertions.assertEquals("catalog.schema.table", columnObject2.parent());
    Assertions.assertEquals("c2", columnObject2.name());
    Assertions.assertEquals(MetadataObject.Type.COLUMN, columnObject2.type());
    Assertions.assertEquals("catalog.schema.table.c2", columnObject2.fullName());

    MetadataObject columnObject3 =
        MetadataObjects.parse("catalog.schema.table.c3", MetadataObject.Type.COLUMN);
    Assertions.assertEquals("catalog.schema.table", columnObject3.parent());
    Assertions.assertEquals("c3", columnObject3.name());
    Assertions.assertEquals(MetadataObject.Type.COLUMN, columnObject3.type());
    Assertions.assertEquals("catalog.schema.table.c3", columnObject3.fullName());

    // Test parent
    MetadataObject parent = MetadataObjects.parent(columnObject);
    Assertions.assertEquals("catalog.schema.table", parent.fullName());
    Assertions.assertEquals("catalog.schema", parent.parent());
    Assertions.assertEquals("table", parent.name());
    Assertions.assertEquals(MetadataObject.Type.TABLE, parent.type());

    // Test incomplete name
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("c1", MetadataObject.Type.COLUMN));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("catalog", MetadataObject.Type.COLUMN));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("catalog.schema", MetadataObject.Type.COLUMN));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("catalog.schema.table", MetadataObject.Type.COLUMN));

    // Test incomplete name list
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.of(Lists.newArrayList("catalog"), MetadataObject.Type.COLUMN));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            MetadataObjects.of(
                Lists.newArrayList("catalog", "schema"), MetadataObject.Type.COLUMN));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            MetadataObjects.of(
                Lists.newArrayList("catalog", "schema", "table"), MetadataObject.Type.COLUMN));
  }

  @Test
  public void testRoleObject() {
    MetadataObject roleObject = MetadataObjects.of(null, "role.test", MetadataObject.Type.ROLE);
    Assertions.assertEquals("role.test", roleObject.fullName());

    MetadataObject roleObject1 = MetadataObjects.of(null, "role", MetadataObject.Type.ROLE);
    Assertions.assertEquals("role", roleObject1.fullName());

    MetadataObject roleObject2 = MetadataObjects.parse("role.test", MetadataObject.Type.ROLE);
    Assertions.assertEquals("role.test", roleObject2.fullName());

    MetadataObject roleObject3 = MetadataObjects.parse("role", MetadataObject.Type.ROLE);
    Assertions.assertEquals("role", roleObject3.fullName());
  }

  @Test
  public void testJobObject() {
    MetadataObject jobObject = MetadataObjects.of(null, "job_12345", MetadataObject.Type.JOB);
    Assertions.assertEquals("job_12345", jobObject.fullName());

    MetadataObject jobObject2 = MetadataObjects.parse("job_12345", MetadataObject.Type.JOB);
    Assertions.assertEquals("job_12345", jobObject2.fullName());

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.of("parent", "job_12345", MetadataObject.Type.JOB));
  }

  @Test
  public void testJobTemplateObject() {
    MetadataObject jobTemplateObject =
        MetadataObjects.of(null, "template_abc", MetadataObject.Type.JOB_TEMPLATE);
    Assertions.assertEquals("template_abc", jobTemplateObject.fullName());

    MetadataObject jobTemplateObject2 =
        MetadataObjects.parse("template_abc", MetadataObject.Type.JOB_TEMPLATE);
    Assertions.assertEquals("template_abc", jobTemplateObject2.fullName());

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.of("parent", "template_abc", MetadataObject.Type.JOB_TEMPLATE));
  }

  /** Covers T1.2. */
  @Test
  public void testGlossaryTermObject() {
    MetadataObject termObject =
        MetadataObjects.of(null, "Active Customer", MetadataObject.Type.GLOSSARY_TERM);
    Assertions.assertNull(termObject.parent());
    Assertions.assertEquals("Active Customer", termObject.fullName());
    Assertions.assertEquals(MetadataObject.Type.GLOSSARY_TERM, termObject.type());

    // A term name can contain dots and slashes; it is parsed as one name.
    MetadataObject dotted = MetadataObjects.parse("v1.2/Churn", MetadataObject.Type.GLOSSARY_TERM);
    Assertions.assertNull(dotted.parent());
    Assertions.assertEquals("v1.2/Churn", dotted.name());

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.of("parent", "Churn", MetadataObject.Type.GLOSSARY_TERM));
  }

  @Test
  public void testDomainObject() {
    MetadataObject domainObject = MetadataObjects.of(null, "finance", MetadataObject.Type.DOMAIN);
    Assertions.assertNull(domainObject.parent());
    Assertions.assertEquals("finance", domainObject.name());
    Assertions.assertEquals("finance", domainObject.fullName());
    Assertions.assertEquals(MetadataObject.Type.DOMAIN, domainObject.type());
    Assertions.assertNull(MetadataObjects.parent(domainObject));

    MetadataObject domainObject2 = MetadataObjects.parse("finance", MetadataObject.Type.DOMAIN);
    Assertions.assertEquals(domainObject, domainObject2);

    MetadataObject domainObject3 =
        MetadataObjects.of(Lists.newArrayList("finance"), MetadataObject.Type.DOMAIN);
    Assertions.assertEquals(domainObject, domainObject3);

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.of("parent", "finance", MetadataObject.Type.DOMAIN));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            MetadataObjects.of(
                Lists.newArrayList("parent", "finance"), MetadataObject.Type.DOMAIN));
  }

  @Test
  public void testViewObject() {
    MetadataObject viewObject =
        MetadataObjects.of("catalog.schema", "view1", MetadataObject.Type.VIEW);
    Assertions.assertEquals("catalog.schema", viewObject.parent());
    Assertions.assertEquals("view1", viewObject.name());
    Assertions.assertEquals(MetadataObject.Type.VIEW, viewObject.type());
    Assertions.assertEquals("catalog.schema.view1", viewObject.fullName());

    MetadataObject viewObject2 =
        MetadataObjects.of(
            Lists.newArrayList("catalog", "schema", "view2"), MetadataObject.Type.VIEW);
    Assertions.assertEquals("catalog.schema", viewObject2.parent());
    Assertions.assertEquals("view2", viewObject2.name());
    Assertions.assertEquals(MetadataObject.Type.VIEW, viewObject2.type());
    Assertions.assertEquals("catalog.schema.view2", viewObject2.fullName());

    MetadataObject viewObject3 =
        MetadataObjects.parse("catalog.schema.view3", MetadataObject.Type.VIEW);
    Assertions.assertEquals("catalog.schema", viewObject3.parent());
    Assertions.assertEquals("view3", viewObject3.name());
    Assertions.assertEquals(MetadataObject.Type.VIEW, viewObject3.type());
    Assertions.assertEquals("catalog.schema.view3", viewObject3.fullName());

    // Test parent
    MetadataObject parent = MetadataObjects.parent(viewObject);
    Assertions.assertEquals("catalog.schema", parent.fullName());
    Assertions.assertEquals("catalog", parent.parent());
    Assertions.assertEquals("schema", parent.name());
    Assertions.assertEquals(MetadataObject.Type.SCHEMA, parent.type());

    // Test incomplete name
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("view1", MetadataObject.Type.VIEW));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("catalog", MetadataObject.Type.VIEW));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("catalog.schema", MetadataObject.Type.VIEW));

    // Test incomplete name list
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.of(Lists.newArrayList("catalog"), MetadataObject.Type.VIEW));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            MetadataObjects.of(Lists.newArrayList("catalog", "schema"), MetadataObject.Type.VIEW));
  }

  @Test
  public void testFunctionObject() {
    MetadataObject functionObject =
        MetadataObjects.of("catalog.schema", "func1", MetadataObject.Type.FUNCTION);
    Assertions.assertEquals("catalog.schema", functionObject.parent());
    Assertions.assertEquals("func1", functionObject.name());
    Assertions.assertEquals(MetadataObject.Type.FUNCTION, functionObject.type());
    Assertions.assertEquals("catalog.schema.func1", functionObject.fullName());

    MetadataObject functionObject2 =
        MetadataObjects.of(
            Lists.newArrayList("catalog", "schema", "func2"), MetadataObject.Type.FUNCTION);
    Assertions.assertEquals("catalog.schema", functionObject2.parent());
    Assertions.assertEquals("func2", functionObject2.name());
    Assertions.assertEquals(MetadataObject.Type.FUNCTION, functionObject2.type());
    Assertions.assertEquals("catalog.schema.func2", functionObject2.fullName());

    MetadataObject functionObject3 =
        MetadataObjects.parse("catalog.schema.func3", MetadataObject.Type.FUNCTION);
    Assertions.assertEquals("catalog.schema", functionObject3.parent());
    Assertions.assertEquals("func3", functionObject3.name());
    Assertions.assertEquals(MetadataObject.Type.FUNCTION, functionObject3.type());
    Assertions.assertEquals("catalog.schema.func3", functionObject3.fullName());

    // Test parent
    MetadataObject parent = MetadataObjects.parent(functionObject);
    Assertions.assertEquals("catalog.schema", parent.fullName());
    Assertions.assertEquals("catalog", parent.parent());
    Assertions.assertEquals("schema", parent.name());
    Assertions.assertEquals(MetadataObject.Type.SCHEMA, parent.type());

    // Test incomplete name
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("func1", MetadataObject.Type.FUNCTION));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("catalog", MetadataObject.Type.FUNCTION));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("catalog.schema", MetadataObject.Type.FUNCTION));
  }

  @Test
  public void testSemanticModelObject() {
    MetadataObject semanticModel =
        MetadataObjects.of("catalog.schema", "sales_model", MetadataObject.Type.SEMANTIC_MODEL);
    Assertions.assertEquals("catalog.schema", semanticModel.parent());
    Assertions.assertEquals("sales_model", semanticModel.name());
    Assertions.assertEquals(MetadataObject.Type.SEMANTIC_MODEL, semanticModel.type());
    Assertions.assertEquals("catalog.schema.sales_model", semanticModel.fullName());

    MetadataObject parsed =
        MetadataObjects.parse("catalog.schema.sales_model", MetadataObject.Type.SEMANTIC_MODEL);
    Assertions.assertEquals(semanticModel, parsed);

    MetadataObject parent = MetadataObjects.parent(semanticModel);
    Assertions.assertEquals("catalog.schema", parent.fullName());
    Assertions.assertEquals(MetadataObject.Type.SCHEMA, parent.type());

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> MetadataObjects.parse("schema.sales_model", MetadataObject.Type.SEMANTIC_MODEL));
  }
}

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
package org.apache.gravitino.policy;

import com.google.common.collect.ImmutableMap;
import java.util.Collections;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestPolicyExecutionSpec {

  private static final String CRON = "0 0 2 * * ?";
  private static final String ZONE = "UTC";

  @Test
  void emptyPeersReuseSingleton() {
    Assertions.assertSame(
        PolicyExecutionSpec.EMPTY,
        PolicyExecutionSpec.of(null, null, null, null, null, null, null));
    Assertions.assertSame(PolicyExecutionSpec.EMPTY, PolicyExecutionSpec.empty());
  }

  @Test
  void commitTriggerFalseIsRetainedWhenAlone() {
    PolicyExecutionSpec spec = PolicyExecutionSpec.of(null, null, null, false, null, null, null);
    Assertions.assertNotSame(PolicyExecutionSpec.EMPTY, spec);
    Assertions.assertEquals(Boolean.FALSE, spec.commitTrigger());
    Assertions.assertTrue(spec.hasAny());
  }

  @Test
  void timeTriggerFalseIsRetainedWhenAlone() {
    PolicyExecutionSpec spec = PolicyExecutionSpec.of(false, null, null, null, null, null, null);
    Assertions.assertNotSame(PolicyExecutionSpec.EMPTY, spec);
    Assertions.assertEquals(Boolean.FALSE, spec.timeTrigger());
    Assertions.assertTrue(spec.hasAny());
  }

  @Test
  void toStringOmitsOptionValues() {
    PolicyExecutionSpec spec =
        PolicyExecutionSpec.of(
            null,
            null,
            null,
            true,
            1000L,
            ImmutableMap.of("password", "secret"),
            ImmutableMap.of("oauth_credential", "id:secret"));

    String text = spec.toString();
    Assertions.assertTrue(text.contains("jobOptionsKeys=[password]"));
    Assertions.assertTrue(text.contains("updaterOptionsKeys=[oauth_credential]"));
    Assertions.assertFalse(text.contains("secret"));
    Assertions.assertFalse(text.contains("id:secret"));
  }

  @Test
  void ofAcceptsTimeTriggerWithCronAndZone() {
    PolicyExecutionSpec spec =
        Assertions.assertDoesNotThrow(
            () ->
                PolicyExecutionSpec.of(
                    true,
                    CRON,
                    ZONE,
                    null,
                    null,
                    ImmutableMap.of("uri", "http://irc"),
                    ImmutableMap.of("metalake", "ml")));
    Assertions.assertEquals(Boolean.TRUE, spec.timeTrigger());
    Assertions.assertEquals(CRON, spec.cronTab());
    Assertions.assertEquals(ZONE, spec.timeZone());
    Assertions.assertNull(spec.commitTrigger());
    Assertions.assertNull(spec.minIntervalMs());
  }

  @Test
  void ofAcceptsCommitTriggerWithMinInterval() {
    PolicyExecutionSpec spec =
        Assertions.assertDoesNotThrow(
            () ->
                PolicyExecutionSpec.of(
                    null,
                    null,
                    null,
                    true,
                    100L,
                    ImmutableMap.of("uri", "http://irc"),
                    ImmutableMap.of("metalake", "ml")));
    Assertions.assertNull(spec.timeTrigger());
    Assertions.assertEquals(Boolean.TRUE, spec.commitTrigger());
    Assertions.assertEquals(100L, spec.minIntervalMs());
  }

  @Test
  void ofAcceptsCommitTriggerTrueAlone() {
    Assertions.assertDoesNotThrow(
        () ->
            PolicyExecutionSpec.of(
                null, null, null, true, null, Collections.emptyMap(), Collections.emptyMap()));
  }

  @Test
  void ofRejectsTimeTriggerWithCommitTriggerTrue() {
    IllegalArgumentException ex =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(true, CRON, ZONE, true, null, null, null));
    Assertions.assertTrue(ex.getMessage().contains("mutually exclusive"));
  }

  @Test
  void ofRejectsTimeTriggerTrueWithoutCronOrZone() {
    IllegalArgumentException missingCron =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(true, null, ZONE, null, null, null, null));
    Assertions.assertTrue(missingCron.getMessage().contains("cronTab"));

    IllegalArgumentException missingZone =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(true, CRON, null, null, null, null, null));
    Assertions.assertTrue(missingZone.getMessage().contains("timeZone"));
  }

  @Test
  void ofRejectsCronOrZoneWithoutTimeTrigger() {
    IllegalArgumentException cron =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(null, CRON, null, null, null, null, null));
    Assertions.assertTrue(cron.getMessage().contains("cronTab"));

    IllegalArgumentException zone =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(false, null, ZONE, null, null, null, null));
    Assertions.assertTrue(zone.getMessage().contains("timeZone"));
  }

  @Test
  void ofRejectsInvalidTimeZone() {
    IllegalArgumentException ex =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(true, CRON, "Not/AZone", null, null, null, null));
    Assertions.assertTrue(ex.getMessage().contains("timeZone"));

    IllegalArgumentException offset =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(true, CRON, "+08:00", null, null, null, null));
    Assertions.assertTrue(offset.getMessage().contains("timeZone"));

    IllegalArgumentException systemV =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(true, CRON, "SystemV/EST5EDT", null, null, null, null));
    Assertions.assertTrue(systemV.getMessage().contains("timeZone"));
  }

  @Test
  void ofAcceptsIanaTimeZone() {
    PolicyExecutionSpec spec =
        Assertions.assertDoesNotThrow(
            () -> PolicyExecutionSpec.of(true, CRON, "Asia/Shanghai", null, null, null, null));
    Assertions.assertEquals("Asia/Shanghai", spec.timeZone());
  }

  @Test
  void ofRejectsMinIntervalWithoutCommitTrigger() {
    IllegalArgumentException ex =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(true, CRON, ZONE, null, 1000L, null, null));
    Assertions.assertTrue(ex.getMessage().contains("minIntervalMs"));
    Assertions.assertTrue(ex.getMessage().contains("commitTrigger"));
  }

  @Test
  void ofRejectsMinIntervalWithCommitTriggerFalse() {
    IllegalArgumentException ex =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(null, null, null, false, 1000L, null, null));
    Assertions.assertTrue(ex.getMessage().contains("minIntervalMs"));
  }

  @Test
  void doesNotParseCronTab() {
    // Cron syntax is owned by the scheduler registration path, not this API type.
    Assertions.assertDoesNotThrow(
        () ->
            PolicyExecutionSpec.of(
                true, "0 2 * *", ZONE, null, null, Collections.emptyMap(), Collections.emptyMap()));
  }

  @Test
  void blankCronAndZoneTreatedAsUnsetWhenTimeTriggerIsNotTrue() {
    Assertions.assertSame(
        PolicyExecutionSpec.EMPTY,
        PolicyExecutionSpec.of(
            null, "   ", "   ", null, null, Collections.emptyMap(), Collections.emptyMap()));
  }

  @Test
  void ofRejectsNegativeMinInterval() {
    IllegalArgumentException ex =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyExecutionSpec.of(null, null, null, true, -1L, null, null));
    Assertions.assertTrue(ex.getMessage().contains("minIntervalMs"));
  }

  @Test
  void ofRejectsBlankOptionValue() {
    IllegalArgumentException ex =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyExecutionSpec.of(
                    null, null, null, null, null, ImmutableMap.of("uri", " "), null));
    Assertions.assertTrue(ex.getMessage().contains("jobOptions"));
  }
}

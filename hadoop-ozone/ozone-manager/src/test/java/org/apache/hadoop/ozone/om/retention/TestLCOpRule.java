/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership.  The ASF
 * licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package org.apache.hadoop.ozone.om.retention;


import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;
import org.apache.hadoop.ozone.om.helpers.OmLCFilter;
import org.apache.hadoop.ozone.om.helpers.OmLCRule;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests TestLCOpRule.
 */
public class TestLCOpRule {
  @Test
  public void testDisabledRule() throws IOException {
    RetentionTestUtils.TestRetentionManager retentionManager =
        new RetentionTestUtils.TestRetentionManager();

    LCOpRule rule = getRule(retentionManager, "", "", false, 3);
    OmKeyInfo key = RetentionTestUtils.getKey(
        Instant.now().minus(5, ChronoUnit.DAYS).getEpochSecond());
    rule.process(key);

    int cnt = retentionManager.getDeletedKeysCount();
    assertEquals(0,
        retentionManager.getDeletedKeysCount(), "Expected 0 deleted keys, found " + cnt);
  }

  @Test
  public void testInApplicableExpiration() throws IOException {
    OmKeyInfo key = RetentionTestUtils.getKey("/spark/logs/log1",
        Instant.now().minus(5, ChronoUnit.DAYS).getEpochSecond());

    RetentionTestUtils.TestRetentionManager retentionManager =
        new RetentionTestUtils.TestRetentionManager();

    LCOpRule rule = getRule(retentionManager, "", "/spark", true, 5);
    rule.process(key);
    int cnt = retentionManager.getDeletedKeysCount();
    assertEquals(0, retentionManager.getDeletedKeysCount(), "Expected 0 deleted keys, found " + cnt);
  }

  @Test
  public void testDistinctPrefix() throws IOException {
    OmKeyInfo key = RetentionTestUtils.getKey("/spark/logs/log1",
        Instant.now().minus(5, ChronoUnit.DAYS).getEpochSecond());

    RetentionTestUtils.TestRetentionManager retentionManager =
        new RetentionTestUtils.TestRetentionManager();

    LCOpRule rule1 = getRule(retentionManager, "/mapr", "", true, 3);
    rule1.process(key);
    int cnt = retentionManager.getDeletedKeysCount();
    assertEquals(0, retentionManager.getDeletedKeysCount(), "Expected 0 deleted keys, found " + cnt);

    LCOpRule rule2 = getRule(retentionManager, "", "/mapr", true, 3);
    rule2.process(key);
    cnt = retentionManager.getDeletedKeysCount();
    assertEquals(0, retentionManager.getDeletedKeysCount(), "Expected 0 deleted keys, found " + cnt);

    // Favor filterPrefix as the rule-prefix is a legacy.
    LCOpRule rule3 = getRule(retentionManager, "/spark", "/mapr", true, 3);
    rule3.process(key);
    cnt = retentionManager.getDeletedKeysCount();
    assertEquals(0, retentionManager.getDeletedKeysCount(), "Expected 0 deleted keys, found " + cnt);

    LCOpRule rule4 = getRule(retentionManager, "/mapr", "/spark", true, 3);
    rule4.process(key);
    cnt = retentionManager.getDeletedKeysCount();
    assertEquals(1, retentionManager.getDeletedKeysCount(), "Expected 1 deleted keys, found " + cnt);
  }

  @Test
  public void testNullFilter() throws IOException {
    String prefix = "spark/";
    OmKeyInfo key = RetentionTestUtils.getKey("spark/logs/log1",
        Instant.now().minus(5, ChronoUnit.DAYS).getEpochSecond());

    OmLCRule omLCRule = new OmLCRule.Builder()
        .setEnabled(true)
        .setPrefix(prefix)
        .setExpiration(new OmLCExpiration.Builder()
            .setDate(Instant.now().minus(5, ChronoUnit.DAYS).toString())
            .build())
        .build();

    RetentionTestUtils.TestRetentionManager retentionManager =
        new RetentionTestUtils.TestRetentionManager();

    LCOpRule rule = new LCOpRule(retentionManager, omLCRule);
    rule.build();
    rule.process(key);
    int cnt = retentionManager.getDeletedKeysCount();
    assertEquals(1, retentionManager.getDeletedKeysCount(), "Expected 1 deleted key, found " + cnt);
  }

  LCOpRule getRule(RetentionManager retentionManager, String prefix, String
      filterPrefix, boolean enabled, int expirationDays) {
    OmLCRule.Builder rBuilder = new OmLCRule.Builder()
        .setEnabled(enabled)
        .setPrefix(prefix)
        .setFilter(new OmLCFilter.Builder()
            .setPrefix(filterPrefix).build());

    if (expirationDays > 0) {
      rBuilder.setExpiration(new OmLCExpiration.Builder()
          .setDays(expirationDays).build());
    }

    LCOpRule rule = new LCOpRule(retentionManager, rBuilder.build());
    rule.build();

    return rule;
  }

}

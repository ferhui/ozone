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


import com.google.common.collect.ImmutableMap;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;
import org.apache.hadoop.ozone.om.helpers.OmLCFilter;
import org.apache.hadoop.ozone.om.helpers.OmLCRule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleRuleAndOperator;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.Map;

import static org.apache.hadoop.ozone.om.retention.RetentionTestUtils.TestRetentionManager;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests TestLCOpRule.
 */
public class TestLCOpRule {
  private RetentionTestUtils.TestRetentionManager retentionManager;
  private final long fiveDaysAgo = Instant.now().minus(5, ChronoUnit.DAYS).toEpochMilli();
  private final Map<String, String> tag1 = Collections.singletonMap("tag1", "value1");
  private final Map<String, String> tag2 = Collections.singletonMap("tag2", "value2");
  private final Map<String, String> tag1Tag2 = ImmutableMap.of("tag1", "value1", "tag2", "value2");

  @BeforeEach
  public void setup() {
    retentionManager = new TestRetentionManager();  }

  @Test
  public void testDisabledRule() throws IOException {
    LCOpRule rule = getRule(retentionManager, null, null, false, 3);
    OmKeyInfo key = RetentionTestUtils.getKey(
        Instant.now().minus(5, ChronoUnit.DAYS).toEpochMilli());
    testKeyProcessing(rule, key, 0);

  }

  @Test
  public void testInApplicableExpiration() throws IOException {
    OmKeyInfo key = RetentionTestUtils.getKey("/spark/logs/log1",
        Instant.now().minus(5, ChronoUnit.DAYS).toEpochMilli());

    LCOpRule rule = getRule(retentionManager, null, "/spark", true, 5);
    testKeyProcessing(rule, key, 0);
  }

  @Test
  public void testDistinctPrefix() throws IOException {
    OmKeyInfo key = RetentionTestUtils.getKey("/spark/logs/log1",
        Instant.now().minus(5, ChronoUnit.DAYS).toEpochMilli());

    LCOpRule rule1 = getRule(retentionManager, "/mapr", null, true, 3);
    testKeyProcessing(rule1, key, 0);

    LCOpRule rule2 = getRule(retentionManager, null, "/mapr", true, 3);
    testKeyProcessing(rule2, key, 0);

    // Favor filterPrefix as the rule-prefix is a legacy.
    retentionManager.reset();
    LCOpRule rule3 = getRule(retentionManager, "/spark", null, true, 3);
    // Matches prefix "/spark"
    testKeyProcessing(rule3, key, 1);

    retentionManager.reset();
    // Matches prefix "/spark"
    LCOpRule rule4 = getRule(retentionManager, null, "/spark", true, 3);
    testKeyProcessing(rule4, key, 1);

  }

  @Test
  public void testEmptyPrefix() throws IOException {
    OmKeyInfo key1 = RetentionTestUtils.getKey("/logs/log1", fiveDaysAgo);
    OmKeyInfo key2 = RetentionTestUtils.getKey("/doc/doc1", fiveDaysAgo);

    // empty("") prefix (indicating all objects)
    LCOpRule rule1 = getRule(retentionManager, "", null, true, 3);
    // All match tags with empty prefix  (indicating all objects).
    testKeyProcessing(rule1, key1, 1);
    testKeyProcessing(rule1, key2, 1);
    // empty("") prefix (indicating all objects)
    LCOpRule rule2 = getRule(retentionManager, null, "", true, 3);
    testKeyProcessing(rule2, key1, 1);
    testKeyProcessing(rule2, key2, 1);
  }

  @Test
  public void testSingleTag() throws IOException {
    OmKeyInfo key1 = RetentionTestUtils.getKey("/logs/log1", fiveDaysAgo, tag1);
    OmKeyInfo key2 = RetentionTestUtils.getKey("/logs/log1", fiveDaysAgo, tag2);
    OmKeyInfo key3 = RetentionTestUtils.getKey("/logs/log1", fiveDaysAgo, tag1Tag2);

    LCOpRule rule1 = getRule(retentionManager, null, null, true, 3, Pair.of("tag1", "value1"), null);

    // Matches tag {"tag1": "value1"}
    testKeyProcessing(rule1, key1, 1);
    testKeyProcessing(rule1, key2, 0);
    // Matches tag {"tag1": "value1"}
    testKeyProcessing(rule1, key3, 1);

    LCOpRule rule2 = getRule(retentionManager, null, null, true, 3, Pair.of("tag1", "value2"), null);
    testKeyProcessing(rule2, key1, 0);
    testKeyProcessing(rule2, key2, 0);
    testKeyProcessing(rule2, key3, 0);
  }

  @Test
  public void testMultiTags() throws IOException {
    OmKeyInfo key1 = RetentionTestUtils.getKey("/logs/log1", fiveDaysAgo, tag1);
    OmKeyInfo key2 = RetentionTestUtils.getKey("/logs/log1", fiveDaysAgo, tag2);
    OmKeyInfo key3 = RetentionTestUtils.getKey("/logs/log1", fiveDaysAgo, tag1Tag2);
    OmKeyInfo key4 = RetentionTestUtils.getKey("/logs/log1", fiveDaysAgo,
        ImmutableMap.of("tag1", "value1", "tag2", "value2", "tag3", "value3"));

    OmLifecycleRuleAndOperator andOperator = getAndOperator(null, tag1Tag2);

    LCOpRule rule1 = getRule(retentionManager, null, null, true, 3, null, andOperator);
    testKeyProcessing(rule1, key1, 0);
    testKeyProcessing(rule1, key2, 0);
    // Matches tag {"tag1": "value1", "tag2": "value2"}
    testKeyProcessing(rule1, key3, 1);
    // Matches tag {"tag1": "value1", "tag2": "value2"}
    testKeyProcessing(rule1, key4, 1);
  }

  @Test
  public void testPrefixAndTags() throws IOException {
    OmKeyInfo key1 = RetentionTestUtils.getKey("/logs/log1", fiveDaysAgo, tag1);
    OmKeyInfo key2 = RetentionTestUtils.getKey("/doc/log1", fiveDaysAgo, tag2);
    OmKeyInfo key3 = RetentionTestUtils.getKey("/logs/log1", fiveDaysAgo, tag1Tag2);
    OmKeyInfo key4 = RetentionTestUtils.getKey("/doc/log1", fiveDaysAgo,
        ImmutableMap.of("tag1", "value1", "tag2", "value2", "tag3", "value3"));

    // empty("") prefix (indicating all objects)
    OmLifecycleRuleAndOperator andOperator = getAndOperator("", tag1Tag2);

    LCOpRule rule1 = getRule(retentionManager, null, null, true, 3, null, andOperator);
    testKeyProcessing(rule1, key1, 0);
    testKeyProcessing(rule1, key2, 0);
    // Matches tags {"tag1": "value1", "tag2": "value2"} with empty prefix (indicating all objects).
    testKeyProcessing(rule1, key3, 1);
    // Matches tags {"tag1": "value1", "tag2": "value2", "tag3": "value3"} with empty prefix  (indicating all objects).
    testKeyProcessing(rule1, key4, 1);

    andOperator = getAndOperator("/doc", tag1);
    LCOpRule rule2 = getRule(retentionManager, null, null, true, 3, null, andOperator);
    testKeyProcessing(rule2, key1, 0);
    testKeyProcessing(rule2, key2, 0);
    testKeyProcessing(rule2, key3, 0);
    // Matches tag {"tag1": "value1"} with prefix "/doc"
    testKeyProcessing(rule2, key4, 1);

    andOperator = getAndOperator("/doc", ImmutableMap.of("tag2", "value2", "tag3", "value3"));
    LCOpRule rule3 = getRule(retentionManager, null, null, true, 3, null, andOperator);
    testKeyProcessing(rule3, key1, 0);
    testKeyProcessing(rule3, key2, 0);
    testKeyProcessing(rule3, key3, 0);
    // Matches tags {"tag2": "value2", "tag3": "value3"} with prefix "/doc"
    testKeyProcessing(rule3, key4, 1);
  }

  @Test
  public void testNullFilter() throws IOException {
    String prefix = "spark/";
    OmKeyInfo key = RetentionTestUtils.getKey("spark/logs/log1", fiveDaysAgo);

    OmLCRule omLCRule = new OmLCRule.Builder()
        .setEnabled(true)
        .setPrefix(prefix)
        .setExpiration(new OmLCExpiration.Builder()
            .setDate(Instant.now().minus(5, ChronoUnit.DAYS).toString())
            .build())
        .build();

    LCOpRule rule = new LCOpRule(retentionManager, omLCRule);
    rule.build();
    rule.process(key);
    int cnt = retentionManager.getDeletedKeysCount();
    assertEquals(1, retentionManager.getDeletedKeysCount(), "Expected 1 deleted key, found " + cnt);
  }

  /**
   * refer to: https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-configuration-examples.html#lifecycle-config-conceptual-ex5.
   * @throws IOException
   */
  @Test
  public void testConflictingPrefix() throws IOException {
    long elevenDaysAgo = Instant.now().minus(11, ChronoUnit.DAYS).toEpochMilli();
    OmKeyInfo key1 = RetentionTestUtils.getKey("/logs/log1", elevenDaysAgo);
    OmKeyInfo key2 = RetentionTestUtils.getKey("/doc/log1", elevenDaysAgo);

    LCOpRule rule1 = getRule(retentionManager, null, "", true, 10, null, null);
    LCOpRule rule2 = getRule(retentionManager, null, "/logs", true, 365, null, null);
    // The multiple rules in the OmLifecycleConfiguration will be checked one by one.
    // In this case, chooses to delete them 10 days after creation.
    testKeyProcessing(rule1, key1, 1);
    testKeyProcessing(rule1, key2, 1);
    testKeyProcessing(rule2, key1, 0);
    testKeyProcessing(rule2, key2, 0);
  }


  /**
   * refer to: https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-configuration-examples.html#lifecycle-config-conceptual-ex5.
   * @throws IOException
   */
  @Test
  public void testConflictingTag() throws IOException {
    long elevenDaysAgo = Instant.now().minus(11, ChronoUnit.DAYS).toEpochMilli();
    OmKeyInfo key1 = RetentionTestUtils.getKey("/logs/log1", elevenDaysAgo, tag1Tag2);
    OmKeyInfo key2 = RetentionTestUtils.getKey("/doc/log1", elevenDaysAgo, tag1Tag2);

    OmLifecycleRuleAndOperator andOperator1 = getAndOperator(null, tag1);
    OmLifecycleRuleAndOperator andOperator2 = getAndOperator(null, tag2);

    LCOpRule rule1 = getRule(retentionManager, null, "", true, 10, null, andOperator1);
    LCOpRule rule2 = getRule(retentionManager, null, "/logs", true, 365, null, andOperator2);
    // The multiple rules in the OmLifecycleConfiguration will be checked one by one.

    // In this case, S3 expires the object 10 days after creation.
    // The object is removed, and therefore the deleting action does not apply.
    testKeyProcessing(rule1, key1, 1);
    testKeyProcessing(rule1, key2, 1);
    testKeyProcessing(rule2, key1, 0);
    testKeyProcessing(rule2, key2, 0);
  }

  LCOpRule getRule(RetentionManager manager, String prefix, String filterPrefix,
      boolean enabled, int expirationDays, Pair<String, String> tag,
      OmLifecycleRuleAndOperator andOperator) {
    OmLCFilter.Builder lcfBuilder = new OmLCFilter.Builder()
        .setPrefix(filterPrefix)
        .setAndOperator(andOperator);
    if (tag != null) {
      lcfBuilder.setTag(tag.getKey(), tag.getValue());
    }
    OmLCRule.Builder rBuilder = new OmLCRule.Builder()
        .setEnabled(enabled)
        .setPrefix(prefix)
        .setFilter(lcfBuilder.build());

    if (expirationDays > 0) {
      rBuilder.setExpiration(new OmLCExpiration.Builder()
          .setDays(expirationDays).build());
    }

    LCOpRule rule = new LCOpRule(manager, rBuilder.build());
    rule.build();

    return rule;
  }

  LCOpRule getRule(RetentionManager manager, String prefix, String
      filterPrefix, boolean enabled, int expirationDays) {
    return getRule(manager, prefix, filterPrefix, enabled, expirationDays, null, null);
  }

  OmLifecycleRuleAndOperator getAndOperator(String prefix, Map<String, String> tags) {
    return new OmLifecycleRuleAndOperator.Builder()
            .setPrefix(prefix)
            .setTags(tags)
            .build();
  }

  private void testKeyProcessing(LCOpRule rule, OmKeyInfo key, int expectedDeletedKeys) throws IOException {
    rule.process(key);
    int actualCount = retentionManager.getDeletedKeysCount();
    assertEquals(expectedDeletedKeys, actualCount, "Expected " + expectedDeletedKeys +
        " deleted keys, found " + actualCount);
    retentionManager.reset();
  }


}

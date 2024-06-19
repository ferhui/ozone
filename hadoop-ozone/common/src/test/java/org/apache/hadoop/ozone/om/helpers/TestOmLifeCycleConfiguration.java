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
package org.apache.hadoop.ozone.om.helpers;

import org.junit.jupiter.api.Test;
import com.google.common.collect.ImmutableMap;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.function.Executable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;

/**
 * Test lifecycle configuration related entities.
 */
public class TestOmLifeCycleConfiguration {

  private static final OmLCFilter VALID_OM_LC_FILTER = getFilter("prefix", null, null);
  private static final OmLifecycleRuleAndOperator VALID_OM_LC_AND_OPERATOR =
      getAndOperator("prefix", Collections.singletonMap("tag1", "value1"));

  @Test
  public void testCreateValidOmLCExpiration() {
    OmLCExpiration exp1 = new OmLCExpiration.Builder()
        .setDays(30)
        .build();
    Assertions.assertDoesNotThrow(exp1::valid);

    OmLCExpiration exp2 = new OmLCExpiration.Builder()
        .setDate("2025-10-10T00:00:00")
        .build();
    Assertions.assertDoesNotThrow(exp2::valid);
  }

  @Test
  public void testCreateInValidOmLCExpiration() {
    OmLCExpiration exp1 = new OmLCExpiration.Builder()
        .setDays(30)
        .setDate("2025-10-10T00:00:00")
        .build();
    assertOMException(exp1::valid, INVALID_REQUEST,
        "Either 'days' or 'date' should be specified, but not both or neither.");

    OmLCExpiration exp2 = new OmLCExpiration.Builder()
        .setDays(-1)
        .build();
    assertOMException(exp2::valid, INVALID_REQUEST,
        "'Days' for Expiration action must be a positive integer");

    OmLCExpiration exp3 = new OmLCExpiration.Builder()
        .setDate(null)
        .build();
    assertOMException(exp3::valid, INVALID_REQUEST,
        "Either 'days' or 'date' should be specified, but not both or neither.");

    OmLCExpiration exp4 = new OmLCExpiration.Builder()
        .setDate("")
        .build();
    assertOMException(exp4::valid, INVALID_REQUEST,
        "Either 'days' or 'date' should be specified, but not both or neither.");

    OmLCExpiration exp5 = new OmLCExpiration.Builder()
        .build();
    assertOMException(exp5::valid, INVALID_REQUEST,
        "Either 'days' or 'date' should be specified, but not both or neither.");

    OmLCExpiration exp6 = new OmLCExpiration.Builder()
        .setDate("10-10-2025")
        .build();
    assertOMException(exp6::valid, INVALID_REQUEST,
        "'Date' must be in ISO 8601 format");

    OmLCExpiration exp7 = new OmLCExpiration.Builder()
        .setDays(0)
        .build();
    assertOMException(exp7::valid, INVALID_REQUEST,
        "Either 'days' or 'date' should be specified, but not both or neither.");
  }

  @Test
  public void testCreateValidOmLCRule() {
    OmLCExpiration exp = new OmLCExpiration.Builder()
        .setDays(30)
        .build();

    OmLCRule r1 = new OmLCRule.Builder()
        .setId("remove Spark logs after 30 days")
        .setEnabled(true)
        .setPrefix("/spark/logs")
        .setExpiration(exp)
        .build();
    Assertions.assertDoesNotThrow(r1::valid);

    // Empty id should generate a 48 (default) bit one.
    OmLCRule r2 = new OmLCRule.Builder()
        .setEnabled(true)
        .setExpiration(exp)
        .build();

    Assertions.assertDoesNotThrow(r2::valid);
    Assertions.assertEquals(OmLCRule.LC_ID_LENGTH, r2.getId().length(),
        "Expected a " + OmLCRule.LC_ID_LENGTH + " length generated ID");
  }

  @Test
  public void testCreateInValidOmLCRule() {
    OmLCExpiration exp = new OmLCExpiration.Builder()
        .setDays(30)
        .build();

    char[] id = new char[OmLCRule.LC_ID_MAX_LENGTH + 1];
    Arrays.fill(id, 'a');

    OmLCRule r1 = new OmLCRule.Builder()
        .setId(new String(id))
        .setExpiration(exp)
        .build();
    assertOMException(r1::valid, INVALID_REQUEST, "ID length should not exceed allowed limit of 255");

    OmLCRule r2 = new OmLCRule.Builder()
        .setId("remove Spark logs after 30 days")
        .setEnabled(true)
        .setPrefix("/spark/logs")
        .setExpiration(null)
        .build();
    assertOMException(r2::valid, INVALID_REQUEST,
        "At least one action needs to be specified in a rule");

    OmLCRule r3 = new OmLCRule.Builder()
        .setId("remove Spark logs after 30 days")
        .setEnabled(true)
        .setPrefix("/spark/logs")
        .setExpiration(new OmLCExpiration.Builder()
            .setDays(30)
            .setDate("10/10/2025")
            .build())
        .build();
    assertOMException(r3::valid, INVALID_REQUEST,
        "Either 'days' or 'date' should be specified, but not both or neither.");
  }

  @Test
  public void testCreateValidLCConfiguration() {
    OmLifecycleConfiguration lcc = new OmLifecycleConfiguration.Builder()
        .setVolume("s3v")
        .setBucket("spark")
        .setOwner("ozone")
        .setRules(Collections.singletonList(new OmLCRule.Builder()
            .setId("spark logs")
            .setExpiration(new OmLCExpiration.Builder()
                .setDays(30)
                .build())
            .build()))
        .build();

    Assertions.assertDoesNotThrow(lcc::valid);
  }

  @Test
  public void testCreateInValidLCConfiguration() {
    OmLCRule rule = new OmLCRule.Builder()
        .setId("spark logs")
        .setExpiration(new OmLCExpiration.Builder().setDays(30).build())
        .build();

    List<OmLCRule> rules = Collections.singletonList(rule);

    OmLifecycleConfiguration lcc0 = getOmLifecycleConfiguration(null, "bucket", "owner", rules);
    assertOMException(lcc0::valid, INVALID_REQUEST, "Volume cannot be blank");

    OmLifecycleConfiguration lcc1 = getOmLifecycleConfiguration("volume", null, "owner", rules);
    assertOMException(lcc1::valid, INVALID_REQUEST, "Bucket cannot be blank");

    OmLifecycleConfiguration lcc2 = getOmLifecycleConfiguration("volume", "bucket", null, rules);
    assertOMException(lcc2::valid, INVALID_REQUEST, "Owner cannot be blank");

    OmLifecycleConfiguration lcc3 = getOmLifecycleConfiguration(
        "volume", "bucket", "owner", Collections.emptyList());
    assertOMException(lcc3::valid, INVALID_REQUEST,
        "At least one rules needs to be specified in a lifecycle configuration");

    List<OmLCRule> rules4 = new ArrayList<>(
        OmLifecycleConfiguration.LC_MAX_RULES + 1);
    for (int i = 0; i < OmLifecycleConfiguration.LC_MAX_RULES + 1; i++) {
      OmLCRule r = new OmLCRule.Builder()
          .setId(Integer.toString(i))
          .setExpiration(new OmLCExpiration.Builder().setDays(30).build())
          .build();
      rules4.add(r);
    }
    OmLifecycleConfiguration lcc4 = getOmLifecycleConfiguration("volume", "bucket", "owner", rules4);
    assertOMException(lcc4::valid, INVALID_REQUEST,
        "The number of lifecycle rules must not exceed the allowed limit of");

    List<OmLCRule> rules5 = rules4.subList(0, rules4.size() - 2);
    // last rule is invalid.
    rules5.add(new OmLCRule.Builder().build());
    OmLifecycleConfiguration lcc5 = getOmLifecycleConfiguration("volume", "bucket", "owner", rules5);

    assertOMException(lcc5::valid, INVALID_REQUEST,
        "At least one action needs to be specified in a rule");
  }

  @Test
  public void testInValidOmLCRulePrefixFilterCoExist() {
    OmLCRule rule1 = getOmLCRule("id", "prefix", true, 1, VALID_OM_LC_FILTER);
    assertOMException(rule1::valid, INVALID_REQUEST, "Filter and Prefix cannot be used together");

    OmLCRule rule2 = getOmLCRule("id", "", true, 1, VALID_OM_LC_FILTER);
    assertOMException(rule2::valid, INVALID_REQUEST, "Filter and Prefix cannot be used together");
  }

  @Test
  public void testValidFilter() {
    OmLCFilter lcFilter1 = getFilter("prefix", null, null);
    Assertions.assertDoesNotThrow(lcFilter1::valid);

    OmLCFilter lcFilter2 = getFilter(null, Pair.of("key", "value"), null);
    Assertions.assertDoesNotThrow(lcFilter2::valid);

    OmLCFilter lcFilter3 = getFilter(null, null, VALID_OM_LC_AND_OPERATOR);
    Assertions.assertDoesNotThrow(lcFilter3::valid);

    OmLCFilter lcFilter4 = getFilter(null, null, null);
    Assertions.assertDoesNotThrow(lcFilter4::valid);

  }

  @Test
  public void testInValidFilter() {
    OmLCFilter lcFilter1 = getFilter("prefix", Pair.of("key", "value"), VALID_OM_LC_AND_OPERATOR);
    assertOMException(lcFilter1::valid, INVALID_REQUEST,
        "Only one of 'Prefix', 'Tag', or 'AndOperator' should be specified");

    OmLCFilter lcFilter2 = getFilter("prefix", Pair.of("key", "value"), null);
    assertOMException(lcFilter2::valid, INVALID_REQUEST,
        "Only one of 'Prefix', 'Tag', or 'AndOperator' should be specified");

    OmLCFilter lcFilter3 = getFilter("prefix", null, VALID_OM_LC_AND_OPERATOR);
    assertOMException(lcFilter3::valid, INVALID_REQUEST,
        "Only one of 'Prefix', 'Tag', or 'AndOperator' should be specified");

    OmLCFilter lcFilter4 = getFilter(null, Pair.of("key", "value"), VALID_OM_LC_AND_OPERATOR);
    assertOMException(lcFilter4::valid, INVALID_REQUEST,
        "Only one of 'Prefix', 'Tag', or 'AndOperator' should be specified");

  }

  @Test
  public void testValidAndOperator() {
    OmLifecycleRuleAndOperator andOperator1 = getAndOperator("prefix", Collections.singletonMap("tag1", "value1"));
    Assertions.assertDoesNotThrow(andOperator1::valid);

    OmLifecycleRuleAndOperator andOperator2 =
        getAndOperator("prefix", ImmutableMap.of("tag1", "value1", "tag2", "value2"));
    Assertions.assertDoesNotThrow(andOperator2::valid);

    OmLifecycleRuleAndOperator andOperator3 = getAndOperator(
        null, ImmutableMap.of("tag1", "value1", "tag2", "value2"));
    Assertions.assertDoesNotThrow(andOperator3::valid);
  }

  @Test
  public void testInValidAndOperator() {
    OmLifecycleRuleAndOperator andOperator1 = getAndOperator("prefix", null);
    assertOMException(andOperator1::valid, INVALID_REQUEST, "'Prefix' alone is not allowed");

    OmLifecycleRuleAndOperator andOperator2 = getAndOperator(null, Collections.singletonMap("tag1", "value1"));
    assertOMException(andOperator2::valid, INVALID_REQUEST,
        "If 'Tags' are specified without 'Prefix', there should be more than one tag");

    OmLifecycleRuleAndOperator andOperator3 = getAndOperator(null, null);
    assertOMException(andOperator3::valid, INVALID_REQUEST, "Either 'Tags' or 'Prefix' must be specified.");
  }

  @Test
  public void testInValidFilterInLCConfiguration() {
    OmLCFilter invalidLCFilter = getFilter("prefix", Pair.of("key", "value"), VALID_OM_LC_AND_OPERATOR);
    OmLCRule rule1 = getOmLCRule("id", null, true, 1, invalidLCFilter);
    OmLifecycleConfiguration lcc0 =
        getOmLifecycleConfiguration("volume", "bucket", "owner", Collections.singletonList(rule1));
    assertOMException(lcc0::valid, INVALID_REQUEST,
        "Only one of 'Prefix', 'Tag', or 'AndOperator' should be specified");
  }

  @Test
  public void testInValidAndOperatorInLCConfiguration() {
    OmLifecycleRuleAndOperator invalidAndOperator = getAndOperator("prefix", null);
    OmLCFilter invalidLCFilter = getFilter("prefix", Pair.of("key", "value"), invalidAndOperator);
    OmLCRule rule1 = getOmLCRule("id", null, true, 1, invalidLCFilter);
    OmLifecycleConfiguration lcc0 =
        getOmLifecycleConfiguration("volume", "bucket", "owner", Collections.singletonList(rule1));
    assertOMException(lcc0::valid,
        INVALID_REQUEST, "Only one of 'Prefix', 'Tag', or 'AndOperator' should be specified.");
  }

  private OmLifecycleConfiguration getOmLifecycleConfiguration(
      String volume, String bucket, String owner, List<OmLCRule> rules) {
    return new OmLifecycleConfiguration.Builder()
        .setVolume(volume)
        .setBucket(bucket)
        .setOwner(owner)
        .setRules(rules)
        .build();
  }

  private OmLCRule getOmLCRule(String id, String prefix, boolean enabled, int expirationDays, OmLCFilter filter) {
    OmLCRule.Builder rBuilder = new OmLCRule.Builder()
        .setEnabled(enabled)
        .setId(id)
        .setPrefix(prefix)
        .setFilter(filter);

    if (expirationDays > 0) {
      rBuilder.setExpiration(new OmLCExpiration.Builder()
          .setDays(expirationDays).build());
    }

    return rBuilder.build();
  }

  private static OmLCFilter getFilter(String filterPrefix, Pair<String, String> filterTag,
      OmLifecycleRuleAndOperator andOperator) {
    OmLCFilter.Builder lcfBuilder = new OmLCFilter.Builder()
        .setPrefix(filterPrefix)
        .setAndOperator(andOperator);
    if (filterTag != null) {
      lcfBuilder.setTag(filterTag.getKey(), filterTag.getValue());
    }
    return lcfBuilder.build();
  }

  private static OmLifecycleRuleAndOperator getAndOperator(String prefix, Map<String, String> tags) {
    return new OmLifecycleRuleAndOperator.Builder()
        .setPrefix(prefix)
        .setTags(tags)
        .build();
  }

  private void assertOMException(Executable action, OMException.ResultCodes expectedResultCode,
      String expectedMessageContent) {
    OMException e = Assertions.assertThrows(OMException.class, action);
    Assertions.assertEquals(expectedResultCode, e.getResult());
    Assertions.assertTrue(e.getMessage().contains(expectedMessageContent),
        "Expected: " + expectedMessageContent + "\n Actual: " + e.getMessage());
  }
}

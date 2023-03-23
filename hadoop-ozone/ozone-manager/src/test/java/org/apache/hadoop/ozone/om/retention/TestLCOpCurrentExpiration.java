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
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;


/**
 * Tests LCOpCurrentExpiration.
 */
public class TestLCOpCurrentExpiration {

  @Test
  public void testCheckDays() {
    int days = 3;
    LCOpCurrentExpiration action = RetentionTestUtils.getExpirationAction(
        days, null);
    Instant now = Instant.now();

    // A key last modified 4 days ago.
    OmKeyInfo key1 = RetentionTestUtils.getKey(now.minus(days + 1,
        ChronoUnit.DAYS).getEpochSecond());
    assertTrue(action.check(key1), "Key is supposed to be expired found unexpired");

    // A key last modified 2 days ago.
    OmKeyInfo key2 = RetentionTestUtils.getKey(now.minus(days - 1,
        ChronoUnit.DAYS).getEpochSecond());
    assertFalse(action.check(key2), "Key is supposed to be unexpired found expired");

    // A key last modified 3 days ago.
    // A key is considered expired if the difference between
    // (last modification day + expiration days) and now >= 1
    OmKeyInfo key3 = RetentionTestUtils.getKey(now.minus(days,
        ChronoUnit.DAYS).getEpochSecond());
    assertFalse(action.check(key3), "Key is supposed to be unexpired found expired");
  }

  @Test
  public void testCheckDate() {
    // A key last modified at 20th Feb 2023.
    OmKeyInfo key = RetentionTestUtils.getKey(
        Instant.parse("2023-02-15T00:00:00Z").getEpochSecond());

    LCOpCurrentExpiration action1 = RetentionTestUtils.getExpirationAction(
        0, "2023-02-20T00:00:00Z");
    // The modification time doesn't matter.
    // A key is considered expired if today - expiration >= 1.
    assertTrue(action1.check(key), "Key is supposed to be expired found unexpired");

    // Future (2 days after now).
    LCOpCurrentExpiration action2 = RetentionTestUtils.getExpirationAction(0,
        Instant.now().plus(2, ChronoUnit.DAYS).toString());
    assertFalse(action2.check(key), "Key is supposed to be unexpired found expired");
  }

}

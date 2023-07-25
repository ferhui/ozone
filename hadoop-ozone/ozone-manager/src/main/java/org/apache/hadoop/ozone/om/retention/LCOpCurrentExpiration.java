/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.ozone.om.retention;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * Represents a current version (If there are versions of the key or the key)
 * expiration action.
 */
public class LCOpCurrentExpiration implements LCOpAction {
  private final RetentionManager retentionManager;
  private final OmLCExpiration expiration;

  public LCOpCurrentExpiration(RetentionManager retentionManager,
      OmLCExpiration expiration) {
    this.retentionManager = retentionManager;
    this.expiration = expiration;
  }

  @Override
  public boolean check(OmKeyInfo key) {
    // There is no concept of creationTime in AWS s3.
    // S3 uses both terms (creation and modification)
    // referring to modification date.
    long creationEpoch = key.getModificationTime();
    Instant creationDate = Instant.ofEpochMilli(creationEpoch);
    Instant now = Instant.now();

    if (expiration.getDays() > 0) {
      Instant expirationDate = creationDate.plus(expiration.getDays(),
          ChronoUnit.DAYS);
      return Duration.between(expirationDate, now).getSeconds() >= 1;
    }

    if (!StringUtils.isEmpty(expiration.getDate())) {
      // The date value must conform to the ISO 8601 format.
      // The time is always midnight UTC.
      Instant expirationDate = Instant.parse(expiration.getDate());
      return Duration.between(expirationDate, now).getSeconds() >= 1;
    }

    // This case should never happen, unless the expiration is invalid.
    return false;
  }

  @Override
  public void process(OmKeyInfo key) throws IOException {
    retentionManager.deleteKey(key);
  }
}

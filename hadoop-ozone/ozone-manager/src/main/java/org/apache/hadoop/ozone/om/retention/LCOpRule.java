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
import org.apache.hadoop.ozone.om.helpers.OmLCRule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Represents rule that applies different actions on a key/object path.
 */
public class LCOpRule {
  private final RetentionManager retentionManager;
  private final OmLCRule omLCRule;
  private final List<LCOpAction> actions;

  public LCOpRule(RetentionManager retentionManager, OmLCRule rule) {
    this.retentionManager = retentionManager;
    this.omLCRule = rule;
    this.actions = new ArrayList<>();
  }

  public void build() {
    if (omLCRule.getExpiration() != null) {
      actions.add(new LCOpCurrentExpiration(retentionManager,
          omLCRule.getExpiration()));
    }
    // Check for all applicable actions (transition, multipart, ....)
    // Whatever action is not null it should be added
  }

  public boolean process(OmKeyInfo key) throws IOException {
    if (!omLCRule.isEnabled()) {
      return false;
    }

    if (!matchingPrefix(key.getKeyName())) {
      return false;
    }

    // TODO: this logic needs to be updated in the future,
    //  There could be some conflicting actions happening
    //  in the same time.
    for (LCOpAction action : actions) {
      if (action.check(key)) {
        action.process(key);
        return true;
      }
    }

    return false;
  }

  private boolean matchingPrefix(String keyName) {
    String prefix = null;
    if (omLCRule.getFilter() != null) {
      prefix = omLCRule.getFilter().getPrefix();
    }
    if (StringUtils.isEmpty(prefix)) {
      // Fallback to rule prefix.
      prefix = omLCRule.getPrefix();
    }
    if (!StringUtils.isEmpty(prefix) && !keyName.startsWith(prefix)) {
      return false;
    }
    return true;
  }
}

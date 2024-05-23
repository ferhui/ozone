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

import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLCRule;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleRuleAndOperator;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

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

    if (omLCRule.isPrefixEnable() && !matchingPrefix(key.getKeyName())) {
      return false;
    }

    if (omLCRule.isTagEnable() && !matchTags(key.getTags())) {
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

  /**
   * Evaluates whether the provided tags match the criteria specified in omLCRule.
   * Tags can be matched in two mutually exclusive ways:
   * 1. A single tag match using omLCRule.getFilter().getTag()
   * 2. All tags match using omLCRule.getFilter().getAndOperator().getTags()
   * @param tags
   * @return
   */
  private boolean matchTags(Map<String, String> tags) {
    if (tags.isEmpty()) {
      return false;
    }

    if (omLCRule.getFilter() != null) {
      Pair<String, String> tag = omLCRule.getFilter().getTag();
      if (tag != null) {
        String value = tags.get(tag.getKey());
        return tag.getValue().equals(value); // Directly return the comparison result.
      } else if (omLCRule.getFilter().getAndOperator() != null) {
        // For And Operator, it must be required that all tags in And Operator
        // can be found in the key's tags.
        OmLifecycleRuleAndOperator andOperator = omLCRule.getFilter().getAndOperator();
        for (Map.Entry<String, String> entry : andOperator.getTags().entrySet()) {
          String value = tags.get(entry.getKey());
          if (!entry.getValue().equals(value)) {
            return false;
          }
        }
        return true; // All tags matched.
      }
    }
    return false;
  }

  /**
   * Checks if the specified keyName starts with a prefix defined in omLCRule.
   * The prefix can appear in one of three mutually exclusive locations:
   * 1. omLCRule.getPrefix()
   * 2. omLCRule.getFilter().getPrefix()
   * 3. omLCRule.getFilter().getAndOperator().getPrefix()
   * An empty prefix ("") is considered to match any keyName.
   * @param keyName
   * @return
   */
  private boolean matchingPrefix(String keyName) {
    String prefix = null;
    if (omLCRule.getFilter() != null) {
      prefix = omLCRule.getFilter().getPrefix();
      if (prefix == null && omLCRule.getFilter().getAndOperator() != null) {
        prefix = omLCRule.getFilter().getAndOperator().getPrefix();
      }
    }
    if (prefix == null) {
      prefix = omLCRule.getPrefix(); // Fallback to rule prefix
    }

    return prefix != null && (prefix.isEmpty() || keyName.startsWith(prefix));
  }
}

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

import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;

import java.io.IOException;

/**
 * Basic block for actions that can be applied on a key
 * (expiration, transition, ...).
 */
public interface LCOpAction {
  /**
   * Check whether the action is eligible for a key/object.
   *
   * @param key key info to be checked.
   * @return true if actions it is ok to apply the action false otherwise.
   * @throws IOException
   */
  boolean check(OmKeyInfo key);

  /**
   * Applies the specified action against a key/object path.
   *
   * @param key key info to be processed.
   * @throws IOException
   */
  void process(OmKeyInfo key) throws IOException;
}

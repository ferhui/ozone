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
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.GetRetentionManagerStatusResponse;

import java.io.IOException;

/**
 * A retention manager interface.
 */
public interface RetentionManager {

  /**
   * Deletes the given key. This is the only supported operation at the moment
   * As the retention service is deleting expired keys only.
   *
   * @param key keyInfo to be deleted.
   * @throws IOException
   */
  void deleteKey(OmKeyInfo key) throws IOException;

  /**
   * Starts the retention manager and do the required initialization.
   */
  void start();

  /**
   * Stops the retention manager and take care of underlying services.
   */
  void stop();

  /**
   * Get the retention manager status.
   */
  GetRetentionManagerStatusResponse status();
}

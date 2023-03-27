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

package org.apache.hadoop.ozone.om;

import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;

import java.io.IOException;
import java.util.List;

/**
 * OM LifecycleConfigurationManager manager interface.
 */
public interface LifecycleConfigurationManager extends IOzoneAcl {

  /**
   * Creates a LifecycleConfiguration.
   *
   * @param lcc - OmLifecycleConfiguration to be created.
   */
  void createLifecycleConfiguration(OmLifecycleConfiguration lcc)
      throws IOException;

  /**
   * Fetches the lifecycle configuration by bucketName.
   *
   * @param bucketName bucketName of the lifecycle configuration
   * @return OmLifecycleConfiguration
   * @throws IOException
   */
  OmLifecycleConfiguration getLifecycleConfiguration(String volumeName,
      String bucketName) throws IOException;

  /**
   * Deletes an existing lifecycle configuration.
   *
   * @param bucketName - Name of the bucket.
   * @throws IOException
   */
  void deleteLifecycleConfiguration(String volumeName, String bucketName)
      throws IOException;

  /**
   * Returns a list of lifecycle configurations represented by
   * {@link OmLifecycleConfiguration} owned by a given user; if user is null,
   * returns all lifecycle configurations.
   *
   * @param userName lifecycle configurations owner
   * @param startKey Optional start bucket name parameter indicating where to
   *                 start the lifecycle configurations listing from, this key
   *                 is excluded from the result.
   * @param maxKeys  The maximum number of lifecycle configurations to return.
   *                 It ensures the size of the result will not exceed this
   *                 limit.
   * @return a list of lifecycle configurations.
   * @throws IOException
   */
  List<OmLifecycleConfiguration> listLifecycleConfigurations(String userName,
      String startKey, int maxKeys) throws IOException;
}

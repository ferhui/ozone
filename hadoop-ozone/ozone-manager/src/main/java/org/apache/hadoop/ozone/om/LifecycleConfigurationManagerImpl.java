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

import com.google.common.base.Preconditions;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.apache.hadoop.ozone.security.acl.RequestContext;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.*;
import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.Resource.*;

/**
 * OM LifecycleConfigurationManager manager implementation.
 */
public class LifecycleConfigurationManagerImpl implements
    LifecycleConfigurationManager {

  private static final Logger LOG =
      LoggerFactory.getLogger(LifecycleConfigurationManagerImpl.class);

  /**
   * OMMetadataManager is used for accessing OM MetadataDB and ReadWriteLock.
   */
  private final OMMetadataManager metadataManager;

  public LifecycleConfigurationManagerImpl(OMMetadataManager metadataManager) {
    this.metadataManager = metadataManager;
  }

  /**
   * Creates a LifecycleConfiguration.
   *
   * @param lcc - OmLifecycleConfiguration to be created.
   */
  @Override
  public void createLifecycleConfiguration(OmLifecycleConfiguration lcc)
      throws IOException {
    Preconditions.checkNotNull(lcc);
    String volumeName = lcc.getVolume();
    String bucketName = lcc.getBucket();

    if (!lcc.isValid()) {
      LOG.debug("Invalid lifecycle configuration arguments: /{}",
          lcc.getFormattedKey());
      throw new OMException("Lifecycle configuration is not valid",
          INVALID_REQUEST);
    }

    metadataManager.getLock().acquireWriteLock(BUCKET_LOCK, volumeName,
        bucketName);

    try {
      String bucketKey = metadataManager.getBucketKey(volumeName, bucketName);
      OmBucketInfo bucketInfo = metadataManager.getBucketTable().get(bucketKey);
      if (null == bucketInfo) {
        LOG.debug("bucket: {} not found in volume: {}.", bucketName,
            volumeName);
        throw new OMException("Bucket doesn't exist", BUCKET_NOT_FOUND);
      }

      if (!bucketInfo.getOwner().equals(lcc.getOwner())) {
        LOG.debug("mismatch owner of bucket: {}", bucketName);
        throw new OMException("Owner is not matching the buckets' owner",
            USER_MISMATCH);
      }

      OmLifecycleConfiguration updatedLcc = lcc.toBuilder()
          .setCreationTime(Time.now()).build();
      commitLifecycleConfigurationToDB(bucketKey, updatedLcc);
    } catch (IOException ex) {
      if (!(ex instanceof OMException)) {
        LOG.error("Lifecycle configuration creation failed for bucket:{} " +
            "in volume:{}", bucketName, volumeName, ex);
      }
      throw ex;
    } finally {
      metadataManager.getLock().releaseWriteLock(BUCKET_LOCK, volumeName,
          bucketName);
    }
  }

  private void commitLifecycleConfigurationToDB(String key,
      OmLifecycleConfiguration lcc) throws IOException {
    metadataManager.getLifecycleConfigurationsTable().put(key, lcc);
  }

  /**
   * Fetches the lifecycle configuration by bucketName.
   *
   * @param bucketName bucketName of the lifecycle configuration
   * @return OmLifecycleConfiguration
   * @throws IOException
   */
  @Override
  public OmLifecycleConfiguration getLifecycleConfiguration(String volumeName,
      String bucketName) throws IOException {
    Preconditions.checkNotNull(bucketName);

    metadataManager.getLock().acquireReadLock(BUCKET_LOCK, volumeName,
        bucketName);

    try {
      String bucketKey = metadataManager.getBucketKey(volumeName, bucketName);
      OmLifecycleConfiguration value = metadataManager
          .getLifecycleConfigurationsTable().get(bucketKey);

      if (value == null) {
        LOG.debug("lifecycle configuration of bucket /{}/{} not found.",
            volumeName, bucketName);
        throw new OMException("Lifecycle configuration not found",
            LIFECYCLE_CONFIGURATION_NOT_FOUND);
      }
      return value;
    } catch (IOException ex) {
      if (!(ex instanceof OMException)) {
        LOG.error("Exception while getting lifecycle configuration for " +
            "bucket: /{}/{}", volumeName, bucketName, ex);
      }
      throw ex;
    } finally {
      metadataManager.getLock().releaseReadLock(BUCKET_LOCK, volumeName,
          bucketName);
    }
  }

  /**
   * Deletes an existing lifecycle configuration.
   *
   * @param bucketName - Name of the bucket.
   * @throws IOException
   */
  @Override
  public void deleteLifecycleConfiguration(String volumeName, String bucketName)
      throws IOException {
    Preconditions.checkNotNull(bucketName);

    metadataManager.getLock().acquireWriteLock(BUCKET_LOCK, volumeName,
        bucketName);

    try {
      String bucketKey = metadataManager.getBucketKey(volumeName, bucketName);
      if (null == metadataManager.getLifecycleConfigurationsTable()
          .get(bucketKey)) {
        LOG.debug("lifecycle configuration of bucket /{}/{} not found.",
            volumeName, bucketName);
        throw new OMException("Lifecycle configuration not found",
            LIFECYCLE_CONFIGURATION_NOT_FOUND);
      }
      commitDeleteLifecycleConfigurationToOMDB(bucketKey);
    } catch (IOException ex) {
      if (!(ex instanceof OMException)) {
        LOG.error("Delete lifecycle configuration failed for bucket: /{}/{}",
            volumeName, bucketName, ex);
      }
      throw ex;
    } finally {
      metadataManager.getLock().releaseWriteLock(BUCKET_LOCK, volumeName,
          bucketName);
    }
  }

  private void commitDeleteLifecycleConfigurationToOMDB(String key)
      throws IOException {
    metadataManager.getLifecycleConfigurationsTable().delete(key);
  }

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
  @Override
  public List<OmLifecycleConfiguration> listLifecycleConfigurations(
      String userName, String startKey, int maxKeys) throws IOException {
    Preconditions.checkNotNull(userName);
    metadataManager.getLock().acquireReadLock(USER_LOCK, userName);
    try {
      return metadataManager.listLifecycleConfigurations(userName, startKey,
          maxKeys);
    } finally {
      metadataManager.getLock().releaseReadLock(USER_LOCK, userName);
    }
  }

  @Override
  public List<OzoneAcl> getAcl(OzoneObj obj) throws IOException {
    return new ArrayList<>();
  }

  @Override
  public boolean checkAccess(OzoneObj ozObject, RequestContext context)
      throws OMException {
    return true;
  }
}

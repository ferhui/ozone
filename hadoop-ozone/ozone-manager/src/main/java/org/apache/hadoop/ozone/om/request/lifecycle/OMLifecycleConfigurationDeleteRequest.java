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

package org.apache.hadoop.ozone.om.request.lifecycle;

import com.google.common.base.Optional;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.util.OmResponseUtil;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.lifecycle.OMLifecycleConfigurationDeleteResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteLifecycleConfigurationResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteLifecycleConfigurationRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.UserInfo;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.ozone.security.acl.OzoneObj;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.INVALID_REQUEST;
import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.Resource.BUCKET_LOCK;

/**
 * Handles DeleteLifecycleConfiguration Request.
 */
public class OMLifecycleConfigurationDeleteRequest extends OMClientRequest {
  private static final Logger LOG =
      LoggerFactory.getLogger(OMLifecycleConfigurationDeleteRequest.class);

  public OMLifecycleConfigurationDeleteRequest(OMRequest omRequest) {
    super(omRequest);
  }

  @Override
  public OMRequest preExecute(OzoneManager ozoneManager) throws IOException {
    if (!ozoneManager.isLifecycleConfigurationEnabled()) {
      throw new OMException("Unsupported operation", INVALID_REQUEST);
    }

    return getOmRequest().toBuilder()
        .setUserInfo(getUserInfo())
        .setDeleteLifecycleConfigurationRequest(getOmRequest()
            .getDeleteLifecycleConfigurationRequest())
        .build();
  }

  @Override
  public OMClientResponse validateAndUpdateCache(OzoneManager ozoneManager,
      long transactionLogIndex) {

    OMMetadataManager metadataManager = ozoneManager.getMetadataManager();

    OMRequest omRequest = getOmRequest();
    DeleteLifecycleConfigurationRequest deleteLifecycleConfigurationRequest =
        omRequest.getDeleteLifecycleConfigurationRequest();

    String volumeName = deleteLifecycleConfigurationRequest.getVolumeName();
    String bucketName = deleteLifecycleConfigurationRequest.getBucketName();

    OMResponse.Builder omResponse = OmResponseUtil.getOMResponseBuilder(
        getOmRequest());

    AuditLogger auditLogger = ozoneManager.getAuditLogger();
    Map<String, String> auditMap = buildVolumeAuditMap(volumeName);
    auditMap.put(OzoneConsts.BUCKET, bucketName);

    UserInfo userInfo = getOmRequest().getUserInfo();
    IOException exception = null;
    boolean acquiredBucketLock = false;
    boolean success = true;
    OMClientResponse omClientResponse = null;

    try {
      if (ozoneManager.getAclsEnabled()) {
        checkAcls(ozoneManager, OzoneObj.ResourceType.BUCKET,
            OzoneObj.StoreType.OZONE, IAccessAuthorizer.ACLType.WRITE,
            volumeName, bucketName, null);
      }

      mergeOmLockDetails(metadataManager.getLock()
          .acquireWriteLock(BUCKET_LOCK, volumeName, bucketName));
      acquiredBucketLock = getOmLockDetails().isLockAcquired();

      String bucketKey = metadataManager.getBucketKey(volumeName, bucketName);

      // Check existence.
      if (!metadataManager.getLifecycleConfigurationsTable().isExist(
          bucketKey)) {
        LOG.debug("lifecycle bucket: {} volume: {} not found ", bucketName,
            volumeName);
        throw new OMException("Lifecycle configurations does not exist",
            OMException.ResultCodes.LIFECYCLE_CONFIGURATION_NOT_FOUND);
      }

      // Update table cache.
      metadataManager.getLifecycleConfigurationsTable().addCacheEntry(
          new CacheKey<>(bucketKey), new CacheValue<>(Optional.absent(),
              transactionLogIndex));

      omResponse.setDeleteLifecycleConfigurationResponse(
          DeleteLifecycleConfigurationResponse.newBuilder());

      omClientResponse = new OMLifecycleConfigurationDeleteResponse(
          omResponse.build(), volumeName, bucketName);

    } catch (IOException ex) {
      success = false;
      exception = ex;
      omClientResponse = new OMLifecycleConfigurationDeleteResponse(
          createErrorOMResponse(omResponse, exception));
    } finally {
      if (acquiredBucketLock) {
        metadataManager.getLock().releaseWriteLock(BUCKET_LOCK, volumeName,
            bucketName);
      }
    }

    // Performing audit logging outside the lock.
    auditLog(auditLogger, buildAuditMessage(
        OMAction.DELETE_LIFECYCLE_CONFIGURATION, auditMap, exception,
            userInfo));

    if (success) {
      LOG.debug("Deleted lifecycle bucket:{} volume:{}", bucketName,
          volumeName);
      return omClientResponse;
    } else {
      LOG.error("Delete lifecycle failed for bucket:{} in volume:{}",
          bucketName, volumeName, exception);
      return omClientResponse;
    }
  }
}

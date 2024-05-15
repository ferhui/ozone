/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package org.apache.hadoop.ozone.om.response.s3.tagging;

import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.request.file.OMFileRequest;
import org.apache.hadoop.ozone.om.response.CleanupTableInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;

import static org.apache.hadoop.ozone.om.OmMetadataManagerImpl.DIRECTORY_TABLE;
import static org.apache.hadoop.ozone.om.OmMetadataManagerImpl.FILE_TABLE;

/**
 * Response for delete object tagging request for FSO bucket.
 */
// TODO: Currently FSO still uses keyTable, but since other FSO response also uses FILE_TABLE, let it be for now.
@CleanupTableInfo(cleanupTables = {FILE_TABLE, DIRECTORY_TABLE})
public class S3DeleteObjectTaggingResponseWithFSO extends S3DeleteObjectTaggingResponse {

  public S3DeleteObjectTaggingResponseWithFSO(@NotNull OMResponse omResponse, @NotNull OmKeyInfo omKeyInfo) {
    super(omResponse, omKeyInfo);
  }

  public S3DeleteObjectTaggingResponseWithFSO(@NotNull OMResponse omResponse) {
    super(omResponse);
  }

  @Override
  protected void addToDBBatch(OMMetadataManager omMetadataManager, BatchOperation batchOperation) throws IOException {
    String volumeName = getOmKeyInfo().getVolumeName();
    String bucketName = getOmKeyInfo().getBucketName();
    OMFileRequest.addToFileTable(omMetadataManager, batchOperation,
        getOmKeyInfo(), omMetadataManager.getVolumeId(volumeName), omMetadataManager.getBucketId(volumeName, bucketName));
  }

  @Override
  public BucketLayout getBucketLayout() {
    return BucketLayout.FILE_SYSTEM_OPTIMIZED;
  }
}

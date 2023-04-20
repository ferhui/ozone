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

import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.om.*;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.upgrade.OMLayoutVersionManager;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteLifecycleConfigurationRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateLifecycleConfigurationRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleConfiguration;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleExpiration;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleFilter;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleRule;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.nio.file.Path;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Base test class for Lifecycle configuration request.
 */
@SuppressWarnings("visibilitymodifier")
public class TestOMLifecycleConfigurationRequest {
  @TempDir
  public Path folder;

  protected OzoneManager ozoneManager;
  protected OMMetrics omMetrics;
  protected OMMetadataManager omMetadataManager;
  protected AuditLogger auditLogger;
  // Just setting ozoneManagerDoubleBuffer which does nothing.

  @BeforeEach
  public void setup() throws Exception {
    ozoneManager = mock(OzoneManager.class);
    omMetrics = OMMetrics.create();
    OzoneConfiguration ozoneConfiguration = new OzoneConfiguration();
    ozoneConfiguration.set(OMConfigKeys.OZONE_OM_DB_DIRS,
        folder.toAbsolutePath().toString());
    omMetadataManager = new OmMetadataManagerImpl(ozoneConfiguration, ozoneManager);
    when(ozoneManager.getMetrics()).thenReturn(omMetrics);
    when(ozoneManager.getMetadataManager()).thenReturn(omMetadataManager);
    when(ozoneManager.getMaxUserVolumeCount()).thenReturn(10L);
    OMLayoutVersionManager lvm = mock(OMLayoutVersionManager.class);
    when(lvm.getMetadataLayoutVersion()).thenReturn(0);
    when(ozoneManager.getVersionManager()).thenReturn(lvm);
    when(ozoneManager.isRatisEnabled()).thenReturn(true);
    auditLogger = mock(AuditLogger.class);
    when(ozoneManager.getAuditLogger()).thenReturn(auditLogger);
    when(ozoneManager.isLifecycleConfigurationEnabled()).thenReturn(true);
    Mockito.doNothing().when(auditLogger).logWrite(any(AuditMessage.class));
  }

  @AfterEach
  public void stop() {
    omMetrics.unRegister();
    Mockito.framework().clearInlineMocks();
  }

  public OMRequest createDeleteLifecycleConfigurationRequest(
      String volumeName, String bucketName) {
    return OMRequest.newBuilder().setDeleteLifecycleConfigurationRequest(
        DeleteLifecycleConfigurationRequest.newBuilder()
            .setVolumeName(volumeName)
            .setBucketName(bucketName))
        .setCmdType(Type.DeleteLifecycleConfiguration)
        .setClientId(UUID.randomUUID().toString()).build();
  }

  public static void addVolumeAndBucketToTable(String volumeName,
      String bucketName, String ownerName, OMMetadataManager omMetadataManager)
      throws Exception {
    OMRequestTestUtils.addVolumeToDB(volumeName, ownerName, omMetadataManager);
    OMRequestTestUtils.addBucketToDB(volumeName, bucketName, omMetadataManager);
  }

  public OMRequest createLifecycleConfigurationRequest(String volumeName,
      String bucketName, String ownerName) {
    return createLifecycleConfigurationRequest(volumeName, bucketName,
        ownerName, true);
  }

  public OMRequest createLifecycleConfigurationRequest(String volumeName,
      String bucketName, String ownerName, boolean addRules) {
    String prefix = "prefix/";
    LifecycleConfiguration.Builder builder = LifecycleConfiguration.newBuilder()
        .setVolume(volumeName)
        .setBucket(bucketName)
        .setOwner(ownerName);

    if (addRules) {
      builder.addRules(LifecycleRule.newBuilder()
          .setEnabled(true)
          .setExpiration(LifecycleExpiration.newBuilder().setDays(3))
          .setFilter(LifecycleFilter.newBuilder().setPrefix(prefix)));
    }

    LifecycleConfiguration lcc = builder.build();

    CreateLifecycleConfigurationRequest createLifecycleConfigurationRequest =
        CreateLifecycleConfigurationRequest.newBuilder()
            .setLifecycleConfiguration(lcc)
            .build();

    return OMRequest.newBuilder().setCreateLifecycleConfigurationRequest(
        createLifecycleConfigurationRequest)
        .setCmdType(Type.CreateLifecycleConfiguration)
        .setClientId(UUID.randomUUID().toString())
        .build();
  }
}

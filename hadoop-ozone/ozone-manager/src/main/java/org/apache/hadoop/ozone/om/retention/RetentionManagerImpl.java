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

import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.RpcController;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OFSPath;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLCRule;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;
import org.apache.hadoop.ozone.om.helpers.OMRatisHelper;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.GetRetentionManagerStatusResponse;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.hadoop.ozone.OzoneConfigKeys.*;
import static org.apache.hadoop.ozone.OzoneConsts.OZONE_URI_DELIMITER;


/**
 * Manages buckets retention (remove expired keys,
 * incomplete multipart upload abortion, ...).
 */
public class RetentionManagerImpl implements RetentionManager {
  private static final int MSECS_PER_SECOND = 1000;
  private static final RpcController NULL_RPC_CONTROLLER = null;
  private static final ClientId CLIENT_ID = ClientId.randomId();
  private static final Logger LOG =
      LoggerFactory.getLogger(RetentionManagerImpl.class);
  private LifecycleMetrics metrics;
  private final AtomicLong runCount = new AtomicLong(0);
  private int iteratorMaxEntries;
  private OzoneConfiguration ozoneConfiguration;

  private OzoneManager om;
  private Thread retentionService;

  private volatile boolean enabled;
  private final Status status;

  private static final class Status {
    private volatile long lastRunStartTime = -1;
    private volatile long lastRunEndTime = -1;
    private volatile long nextRunStartTime = -1;
    private volatile long currentRunStartTime = -1;
    private volatile boolean running = false;

    Status() {
      this.lastRunStartTime = -1;
      this.lastRunEndTime = -1;
      this.nextRunStartTime = -1;
      this.currentRunStartTime = -1;
      this.running = false;
    }

    public long getLastRunStartTime() {
      return lastRunStartTime;
    }

    public long getLastRunEndTime() {
      return lastRunEndTime;
    }

    public long getNextRunStartTime() {
      return nextRunStartTime;
    }

    public long getCurrentRunStartTime() {
      return currentRunStartTime;
    }

    public boolean isRunning() {
      return running;
    }

    public synchronized void setLastRunStartTime(long lastRunStartTime) {
      this.lastRunStartTime = lastRunStartTime;
    }

    public synchronized void setLastRunEndTime(long lastRunEndTime) {
      this.lastRunEndTime = lastRunEndTime;
    }

    public synchronized void setNextRunStartTime(long nextRunStartTime) {
      this.nextRunStartTime = nextRunStartTime;
    }

    public synchronized void setCurrentRunStartTime(long currentRunStartTime) {
      this.currentRunStartTime = currentRunStartTime;
    }

    public synchronized void setRunning(boolean running) {
      this.running = running;
    }
  }

  public RetentionManagerImpl(OzoneConfiguration conf, OzoneManager om) {
    this.status = new Status();
    init(conf, om);
  }

  public RetentionManagerImpl() {
    this.status = new Status();
    iteratorMaxEntries = OZONE_RETENTION_MANAGER_ITERATOR_MAX_ENTRIES_DEFAULT;
  }

  /**
   * Process a lifecycle configuration, usually it is a 1-1 match with bucket,
   * I should not proceed if the bucket doesn't exist.
   *
   * @param lcc the lifecycle configuration
   */
  private void processLifeCycleConfiguration(OmLifecycleConfiguration lcc) {
    String volume = lcc.getVolume();
    String bucket = lcc.getBucket();
    Instant start = Instant.now();
    metrics.incProcessLifecycleCount(bucket);
    LOG.info("Started processing lifecycle configuration volume: " + volume +
        " bucket: " + bucket);

    KeyIterator iterator = null;
    try {
      iterator = new KeyIterator(volume, bucket, "");
    } catch (IOException e) {
      LOG.warn("Cannot list bucket: " + bucket + " in volume: " + volume);
      return;
    }

    while (iterator.hasNext() && isEnabled()) {
      OmKeyInfo keyInfo = iterator.next();

      for (OmLCRule rule : lcc.getRules()) {
        if (!rule.isEnabled()) {
          continue;
        }
        metrics.incCheckKeyCount(bucket);
        if(processLifeCycleRule(keyInfo, rule)) {
          if (rule.isPrefixEnable()) {
            metrics.incProcessKeyByPrefixSuccessCount(bucket);
          }
          if (rule.isTagEnable()) {
            metrics.incProcessKeyByTagSuccessCount(bucket);
          }
          break;
        }
      }
    }

    Instant end = Instant.now();
    Duration duration = Duration.between(start, end);
    metrics.totalProcessTimeMs(bucket, duration.toMillis());
    LOG.info("Finished processing lifecycle configuration volume: " + volume +
        " bucket: " + bucket + " task time: " + duration.toMillis() + "ms");
  }

  /**
   * Runs a single rule against given keyInfo.
   *
   * @param keyInfo
   * @param rule
   */
  public boolean processLifeCycleRule(OmKeyInfo keyInfo, OmLCRule rule) {
    LCOpRule lcOpRule = new LCOpRule(this, rule);

    // Late building, will not be built in case the keys cannot be fetched.
    lcOpRule.build();

    try {
      return lcOpRule.process(keyInfo);
    } catch (IOException e) {
      LOG.warn("Cannot process key: " + keyInfo.getPath(), e);
    }

    return false;
  }

  /**
   * Deletes the given key, it takes care of Ratis being enabled/disabled.
   * @param key keyInfo to be deleted.
   * @throws IOException
   */
  @Override
  public void deleteKey(OmKeyInfo key) throws IOException {
    String keyPath = keyToPath(key);
    OFSPath path = new OFSPath(keyPath, ozoneConfiguration);
    OzoneManagerProtocolProtos.OMRequest omRequest =
        getRetentionDeleteKeysRequest(path);
    try {
      submitRequest(omRequest);
    } catch (Throwable e) {
      LOG.error("Couldn't send delete request.", e);
    }
  }

  /**
   * Returns a path from a given key volume/bucket/key,
   * in case ozone uri delimiter is "/".
   * @param key
   * @return a path
   */
  private static String keyToPath(OmKeyInfo key) {
    return key.getVolumeName() + OZONE_URI_DELIMITER + key.getBucketName() +
        OZONE_URI_DELIMITER + key.getKeyName();
  }

  /**
   * Constructs a key deletion request for Ratis.
   * @param omRequest
   * @return
   */
  private RaftClientRequest getRatisRequest(
      OzoneManagerProtocolProtos.OMRequest omRequest) {
    return RaftClientRequest.newBuilder()
        .setClientId(CLIENT_ID)
        .setServerId(om.getOmRatisServer().getRaftPeerId())
        .setGroupId(om.getOmRatisServer().getRaftGroupId())
        .setCallId(runCount.getAndIncrement())
        .setMessage(
            Message.valueOf(
                OMRatisHelper.convertRequestToByteString(omRequest)))
        .setType(RaftClientRequest.writeRequestType())
        .build();
  }

  /**
   * Submits a deletion request and takes care of ratis.
   * @param omRequest
   * @throws Exception
   */
  private void submitRequest(OzoneManagerProtocolProtos.OMRequest omRequest)
      throws Exception {
    if (om.isRatisEnabled()) {
      OMClientRequest omClientRequest =
          OzoneManagerRatisUtils.createClientRequest(omRequest, om);
      omRequest = omClientRequest.preExecute(om);
      RaftClientRequest req = getRatisRequest(omRequest);
      om.getOmRatisServer().submitRequest(omRequest, req);
    } else {
      om.getOmServerProtocol().
          submitRequest(NULL_RPC_CONTROLLER, omRequest);
    }
  }

  /**
   * Constructs a key deletion request.
   * @param keyPath path of the key to be deleted
   * @return OzoneManagerProtocolProtos.OMRequest
   */
  private OzoneManagerProtocolProtos.OMRequest getRetentionDeleteKeysRequest(
      OFSPath keyPath) {
    String volumeName = keyPath.getVolumeName();
    String bucketName = keyPath.getBucketName();
    String keyName = keyPath.getKeyName();
    List<String> keysList = new ArrayList<>();
    keysList.add(keyName);
    OzoneManagerProtocolProtos.DeleteKeyArgs.Builder deleteKeyArgs =
        OzoneManagerProtocolProtos.DeleteKeyArgs.newBuilder()
            .setBucketName(bucketName)
            .setVolumeName(volumeName);
    deleteKeyArgs.addAllKeys(keysList);
    OzoneManagerProtocolProtos.DeleteKeysRequest deleteKeysRequest =
        OzoneManagerProtocolProtos.DeleteKeysRequest.newBuilder()
            .setDeleteKeys(deleteKeyArgs)
            .setRetentionDeletion(true)
            .build();
    OzoneManagerProtocolProtos.OMRequest omRequest =
        null;
    try {
      omRequest = OzoneManagerProtocolProtos.OMRequest.newBuilder()
          .setClientId(CLIENT_ID.toString())
          .setUserInfo(getUserInfo())
          .setDeleteKeysRequest(deleteKeysRequest)
          .setCmdType(OzoneManagerProtocolProtos.Type.DeleteKeys)
          .build();
    } catch (IOException e) {
      LOG.error("Couldn't get userinfo", e);
    }
    return omRequest;
  }

  /**
   * Fetches the userInfo that will be used for key deletion requests.
   * @return the userInfo object
   * @throws IOException
   */
  OzoneManagerProtocolProtos.UserInfo getUserInfo() throws IOException {
    UserGroupInformation user = UserGroupInformation.getCurrentUser();
    InetAddress remoteAddress = om.getOmRpcServerAddr().getAddress();
    OzoneManagerProtocolProtos.UserInfo.Builder userInfo =
        OzoneManagerProtocolProtos.UserInfo.newBuilder();
    if (user != null) {
      userInfo.setUserName(user.getUserName());
    }

    if (remoteAddress != null) {
      userInfo.setHostName(remoteAddress.getHostName());
      userInfo.setRemoteAddress(remoteAddress.getHostAddress());
    }

    return userInfo.build();
  }

  public void init(OzoneConfiguration conf, OzoneManager ozoneManager) {
    this.ozoneConfiguration = conf;
    this.om = ozoneManager;
    this.metrics = LifecycleMetrics.create();
    this.enabled = conf.getBoolean(
        OZONE_RETENTION_MANAGER_ENABLED_KEY,
        OZONE_RETENTION_MANAGER_ENABLED_DEFAULT);
    this.iteratorMaxEntries = conf.getInt(
        OZONE_RETENTION_MANAGER_ITERATOR_MAX_ENTRIES_KEY,
        OZONE_RETENTION_MANAGER_ITERATOR_MAX_ENTRIES_DEFAULT);
  }

  /**
   * Initializes the retentions service and starts it.
   */
  @Override
  public synchronized void start() {
    if (retentionService == null) {
      LOG.info("Starting retention service");
      retentionService = new Thread(new RetentionService(
          ozoneConfiguration), "Retention Service");
      retentionService.setDaemon(true);
      retentionService.start();
    }
  }

  /**
   * Interrupt the retention service thread.
   */
  @Override
  public synchronized void stop() {
    if (retentionService != null) {
      LOG.info("Stopping retention service");
      retentionService.interrupt();
      retentionService = null;
    }
    if (status != null) {
      status.setNextRunStartTime(-1);
    }
    LifecycleMetrics.destroy();
  }

  public GetRetentionManagerStatusResponse status() {
    return GetRetentionManagerStatusResponse.newBuilder()
        .setLastRunStartTime(status.getLastRunStartTime())
        .setLastRunEndTime(status.getLastRunEndTime())
        .setNextRunStartTime(status.getNextRunStartTime())
        .setCurrentRunStartTime(status.getCurrentRunStartTime())
        .setIsRunning(status.isRunning())
        .setIsEnabled(enabled)
        .build();
  }

  /**
   * The retention service will be running and checking periodically for
   * expired keys.
   */
  protected class RetentionService implements Runnable {
    private final long retentionServiceInterval;

    private final ThreadPoolExecutor executor;

    RetentionService(OzoneConfiguration conf) {
      long retentionIntervalSeconds = conf.getLong(
          OZONE_RETENTION_MANAGER_INTERVAL_SECONDS_KEY,
          OZONE_RETENTION_MANAGER_INTERVAL_SECONDS_DEFAULT);
      this.retentionServiceInterval =
          retentionIntervalSeconds * MSECS_PER_SECOND;
      LOG.info("The configured retention service interval is " +
          retentionIntervalSeconds + " seconds.");

      int retentionServiceCorePoolSize = conf.getInt(
          OZONE_RETENTION_MANAGER_POOL_SIZE_KEY,
          OZONE_RETENTION_MANAGER_POOL_SIZE_DEFAULT);
      LOG.info("The configured retention service pool size is " +
          retentionServiceCorePoolSize + ".");

      this.executor = new ThreadPoolExecutor(retentionServiceCorePoolSize,
          retentionServiceCorePoolSize, 1,
          TimeUnit.SECONDS, new ArrayBlockingQueue<>(1024),
          new ThreadPoolExecutor.CallerRunsPolicy());
    }

    @Override
    public void run() {
      if (!isEnabled()) {
        return;
      }
      if (retentionServiceInterval <= 0) {
        LOG.error("Cannot start retention manager with negative or zero interval.");
        return;
      }
      long now, end;
      while (true) {
        now = Time.now();
        end = ceiling(now, retentionServiceInterval);
        status.setNextRunStartTime(end);
        Set<String> buckets = new HashSet<>();

        try {
          // sleep for interval
          Thread.sleep(end - now);
          // if not leader, thread will always be sleeping
          if (!om.isLeaderReady()) {
            continue;
          }
        } catch (InterruptedException e) {
          break;
        }

        try {
          status.setRunning(true);
          status.setNextRunStartTime(-1);
          status.setCurrentRunStartTime(Time.now());
          now = Time.now();
          if (now >= end) {

            LifeCycleConfigurationIterator iterator = null;

            try {
              iterator = new LifeCycleConfigurationIterator("", null);
            } catch (IOException e) {
              LOG.warn("Was not able to fetch lifecycle configurations", e);
              return;
            }

            long lifecycleConfigurationCnt = 0;
            while (iterator.hasNext() && isEnabled()) {
              lifecycleConfigurationCnt++;
              OmLifecycleConfiguration lcc = iterator.next();
              try {
                lcc.valid();
              } catch (OMException exception) {
                // Skipping invalid rules
                LOG.error("Invalid lifecycle configuration for bucket {}: {}",
                    lcc.getBucket(), exception.getMessage());
                continue;
              }
              buckets.add(lcc.getBucket());
              executor.submit(() -> processLifeCycleConfiguration(lcc));
              metrics.setLifecycleActiveThreadCount(executor.getActiveCount());
              metrics.setLifecycleMaxThreadCount(executor.getMaximumPoolSize());
            }
            metrics.setLifecycleConfigurationCount(lifecycleConfigurationCnt);
            LOG.debug("Processed {} lifecycle configurations",
                lifecycleConfigurationCnt);
            metrics.removeDeletedBucketMetrics(buckets);
          }
        } catch (Exception e) {
          LOG.warn("RuntimeException during RetentionService.run(): ", e);
        } finally {
          status.setRunning(false);
          status.setLastRunStartTime(status.getCurrentRunStartTime());
          status.setCurrentRunStartTime(-1);
          status.setLastRunEndTime(Time.now());
        }
      }
      executor.shutdown();
      try {
        executor.awaitTermination(60, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        LOG.error("Error attempting to shutdown", e);
        Thread.currentThread().interrupt();
      }
    }

    private long ceiling(long time, long interval) {
      return floor(time, interval) + interval;
    }

    private long floor(long time, long interval) {
      return (time / interval) * interval;
    }
  }

  /**
   * A helper class that facilitates walking through keys of a bucket and
   * an optional prefix.
   */
  private class KeyIterator implements Iterator<OmKeyInfo> {

    private final String volumeName;
    private final String bucketName;
    private String keyPrefix = null;
    private Iterator<OmKeyInfo> currentIterator;
    private OmKeyInfo currentValue;

    /**
     * Creates an Iterator to iterate over all keys after prevKey in the bucket.
     * If prevKey is null it iterates from the first key in the bucket.
     * The returned keys match key prefix.
     *
     * @param keyPrefix
     */
    KeyIterator(String volumeName, String bucketName, String keyPrefix,
        String prevKey) throws IOException {
      this.volumeName = volumeName;
      this.bucketName = bucketName;
      this.keyPrefix = keyPrefix;
      this.currentValue = null;
      this.currentIterator = getNextListOfKeys(prevKey).iterator();
    }

    KeyIterator(String volumeName, String bucketName, String keyPrefix)
        throws IOException {
      this(volumeName, bucketName, keyPrefix, null);
    }

    @Override
    public boolean hasNext() {
      if (!currentIterator.hasNext() && currentValue != null) {
        try {
          currentIterator =
              getNextListOfKeys(currentValue.getKeyName()).iterator();
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }
      return currentIterator.hasNext();
    }

    @Override
    public OmKeyInfo next() {
      if (hasNext()) {
        currentValue = currentIterator.next();
        return currentValue;
      }
      throw new NoSuchElementException();
    }

    /**
     * Gets the next set of key list using proxy.
     *
     * @param prevKey
     * @return {@code List<OmKeyInfo>}
     */
    List<OmKeyInfo> getNextListOfKeys(String prevKey) throws
        IOException {
      metrics.incSentListRequestCount(bucketName);
      return om.listKeys(volumeName, bucketName, prevKey, keyPrefix,
          iteratorMaxEntries).getKeys();
    }
  }

  private final class LifeCycleConfigurationIterator implements
      Iterator<OmLifecycleConfiguration> {
    private final String userName;
    private OmLifecycleConfiguration currentValue;
    private Iterator<OmLifecycleConfiguration> currentIterator;

    private LifeCycleConfigurationIterator(String userName, String prevKey)
        throws IOException {
      this.userName = userName;
      this.currentValue = null;
      this.currentIterator = getNextList(prevKey).iterator();
    }

    @Override
    public boolean hasNext() {
      if (!currentIterator.hasNext() && currentValue != null) {
        try {
          currentIterator = getNextList(currentValue.getFormattedKey())
              .iterator();
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }
      return currentIterator.hasNext();
    }

    @Override
    public OmLifecycleConfiguration next() {
      if (hasNext()) {
        currentValue = currentIterator.next();
        return currentValue;
      }
      throw new NoSuchElementException();
    }

    List<OmLifecycleConfiguration> getNextList(String prevKey) throws
        IOException {
      return om.listAllLifeCycleConfigurations(prevKey, iteratorMaxEntries);
    }
  }

  public boolean isEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  @VisibleForTesting
  public Thread getRetentionService() {
    return retentionService;
  }
}

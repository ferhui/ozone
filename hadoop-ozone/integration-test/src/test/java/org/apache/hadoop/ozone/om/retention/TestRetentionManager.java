/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package org.apache.hadoop.ozone.om.retention;

import org.apache.commons.io.IOUtils;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.contract.ContractTestUtils;
import org.apache.hadoop.fs.ozone.BasicRootedOzoneClientAdapterImpl;
import org.apache.hadoop.fs.ozone.RootedOzoneFileSystem;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.TestDataUtil;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;
import org.apache.hadoop.ozone.om.helpers.OmLCFilter;
import org.apache.hadoop.ozone.om.helpers.OmLCRule;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.ReflectionUtils;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeoutException;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_FS_ITERATE_BATCH_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_LIFECYCLE_CONFIGURATION_ENABLED_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_RETENTION_MANAGER_ENABLED_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_RETENTION_MANAGER_INTERVAL_SECONDS_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_RETENTION_MANAGER_POOL_SIZE_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_S3_VOLUME_NAME;
import static org.apache.hadoop.ozone.OzoneConsts.OZONE_URI_DELIMITER;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.isNull;

/**
 * Tests for retention manager.
 */
@RunWith(Parameterized.class)
public class TestRetentionManager {
  private static final int WAIT_FOR_MILLIS = 6000;
  private static final Logger LOG =
      LoggerFactory.getLogger(TestRetentionManager.class);
  private static String owner;
  private static OzoneConfiguration conf;
  private static MiniOzoneCluster cluster = null;
  private static boolean enableAcl;
  private static FileSystem fs;
  private static RootedOzoneFileSystem ofs;
  private static ObjectStore objectStore;
  private static BasicRootedOzoneClientAdapterImpl adapter;
  private static boolean omRatisEnabled;
  private static String volumeName;
  private static Path volumePath;
  private static String bucketName;
  // Store path commonly used by tests that test functionality within a bucket
  private static Path bucketPath;
  private static String rootPath;

  private static Class<? extends RetentionManager> klass;
  private RetentionManager retentionManager;


  public TestRetentionManager(Class<? extends RetentionManager> clazz,
                              boolean enableOMRatis, boolean isAclEnabled) {
    klass = clazz;
    omRatisEnabled = enableOMRatis;
    enableAcl = isAclEnabled;
  }

  @Parameterized.Parameters
  public static Collection<Object[]> data() {
    return Arrays.asList(
        new Object[]{RetentionManagerImpl.class, false, false},
        new Object[]{RetentionManagerImpl.class, false, true},
        new Object[]{RetentionManagerImpl.class, true, false},
        new Object[]{RetentionManagerImpl.class, true, true}
    );
  }

  @BeforeClass
  public static void init() throws Exception {
    conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_RETENTION_MANAGER_ENABLED_KEY, true);
    conf.setBoolean(OMConfigKeys.OZONE_OM_RATIS_ENABLE_KEY, omRatisEnabled);
    conf.setBoolean(OzoneConfigKeys.OZONE_ACL_ENABLED, enableAcl);
    conf.set(OZONE_S3_VOLUME_NAME, "s3v");
    conf.setBoolean(OZONE_LIFECYCLE_CONFIGURATION_ENABLED_KEY, true);
    cluster = MiniOzoneCluster.newBuilder(conf)
        .setNumDatanodes(3)
        .build();
    cluster.waitForClusterToBeReady();
    OzoneClient client = cluster.newClient();
    objectStore = client.getObjectStore();

    OzoneBucket bucket = TestDataUtil.createBucket(client, "s3v", "spark");
    TestDataUtil.createBucket(client, "s3v", "mapr");
    TestDataUtil.createBucket(client, "s3v", "presto");
    volumeName = bucket.getVolumeName();
    volumePath = new Path(OZONE_URI_DELIMITER, volumeName);
    bucketName = bucket.getName();
    bucketPath = new Path(volumePath, bucketName);

    rootPath = String.format("%s://%s/",
        OzoneConsts.OZONE_OFS_URI_SCHEME, conf.get(OZONE_OM_ADDRESS_KEY));
    owner = UserGroupInformation.getCurrentUser().getShortUserName();

    // Set the fs.defaultFS and start the filesystem
    conf.set(CommonConfigurationKeysPublic.FS_DEFAULT_NAME_KEY, rootPath);
    // Set the number of keys to be processed during batch operate.
    conf.setInt(OZONE_FS_ITERATE_BATCH_SIZE, 5);
    // fs.ofs.impl would be loaded from META-INF, no need to manually set it
    fs = FileSystem.get(conf);
    ofs = (RootedOzoneFileSystem) fs;
    adapter = (BasicRootedOzoneClientAdapterImpl) ofs.getAdapter();

    conf.setInt(OZONE_RETENTION_MANAGER_INTERVAL_SECONDS_KEY, 1);
    conf.setInt(OZONE_RETENTION_MANAGER_POOL_SIZE_KEY, 1);
  }

  @AfterClass
  public static void teardown() {
    if (cluster != null) {
      cluster.shutdown();
    }
    IOUtils.closeQuietly(fs);
  }

  @Before
  public void setup() {
    retentionManager = ReflectionUtils.newInstance(klass, conf);

    if (retentionManager instanceof RetentionManagerImpl) {
      RetentionManagerImpl rm = (RetentionManagerImpl) this.retentionManager;
      OzoneManager om = Mockito.spy(cluster.getOzoneManager());
      try {
        Mockito.when(om.listAllLifeCycleConfigurations(isNull(), anyInt()))
            .thenReturn(getLifeCycleList());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
      rm.init(conf, om);
      rm.start();
    }
  }

  @After
  public void stopRetentionService() {
    retentionManager.stop();
  }

  @Test
  public void testExpiredKeyWithPrefixGetsDeleted() throws IOException {
    Path keyPath = new Path("/s3v/spark/logs/log1.txt");
    ContractTestUtils.touch(fs, keyPath);
    try {
      GenericTestUtils.waitFor(() -> {
        try {
          return !fs.exists(keyPath);
        } catch (IOException e) {
          LOG.error("Checking a key existence failed", e);
          Assert.fail("Checking a key existence failed");
          return false;
        }
      }, 1000, WAIT_FOR_MILLIS);
      Assert.assertFalse(keyPath + " is not deleted.", fs.exists(
          keyPath));
    } catch (TimeoutException | InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testRetentionManagerStatus()
      throws IOException, InterruptedException, TimeoutException {
    GenericTestUtils.waitFor(() -> retentionManager.status().getNextRunStartTime() > 0,
        100, WAIT_FOR_MILLIS);

    Path keyPath = new Path("/s3v/spark/logs/log1.txt");
    ContractTestUtils.touch(fs, keyPath);
    GenericTestUtils.waitFor(() -> {
      try {
        return !fs.exists(keyPath);
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }, 300, WAIT_FOR_MILLIS);

    Assert.assertTrue("LastRunStartTime should larger than 0",
        retentionManager.status().getLastRunStartTime() > 0);
    Assert.assertTrue("LastRunEndTime should larger than 0",
        retentionManager.status().getLastRunEndTime() > 0);
  }

  @Test
  public void testRetentionManagerRestart()
      throws IOException, InterruptedException, TimeoutException {
    if (retentionManager instanceof RetentionManagerImpl) {
      retentionManager.stop();
      RetentionManagerImpl rm = (RetentionManagerImpl) this.retentionManager;
      // retention Service Thread should be null after stopping
      Assert.assertNull(rm.getRetentionService());
      retentionManager.start();
      Assert.assertNotNull(rm.getRetentionService());
      // Key can be deleted after restarting
      Path keyPath = new Path("/s3v/spark/backup/backup1.tar.gz");
      ContractTestUtils.touch(fs, keyPath);
      GenericTestUtils.waitFor(() -> {
        try {
          return !fs.exists(keyPath);
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }, 300, WAIT_FOR_MILLIS);
      // key can be deleted normally after restarting
      Assert.assertFalse(keyPath + " is not deleted.", fs.exists(
          keyPath));
    }
  }

  @Test
  public void testExpiredKeyWithFilterPrefixGetsDeleted() throws IOException {
    Path keyPath = new Path("/s3v/spark/backup/backup1.tar.gz");
    ContractTestUtils.touch(fs, keyPath);
    try {
      GenericTestUtils.waitFor(() -> {
        try {
          return !fs.exists(keyPath);
        } catch (IOException e) {
          LOG.error("Checking a key existence failed", e);
          Assert.fail("Checking a key existence failed");
          return false;
        }
      }, 300, WAIT_FOR_MILLIS);
      Assert.assertFalse(keyPath + " is not deleted.", fs.exists(keyPath));
    } catch (TimeoutException | InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testUnexpiredKeyNotDeleted() throws IOException {
    Path keyPath = new Path("/s3v/spark/test.txt");
    ContractTestUtils.touch(fs, keyPath);
    try {
      GenericTestUtils.waitFor(() -> {
        try {
          return !fs.exists(keyPath);
        } catch (IOException e) {
          LOG.error("Checking a key existence failed", e);
          Assert.fail("Checking a key existence failed");
          return false;
        }
      }, 300, WAIT_FOR_MILLIS);
      Assert.fail(keyPath + " is not expired yet and is not " +
          "supposed to be deleted");
    } catch (TimeoutException e) {
      // Do nothing, this is expected.
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testDisabledRuleNotEvaluated()
          throws IOException {
    Path keyPath = new Path("/s3v/mapr/key1");
    ContractTestUtils.touch(fs, keyPath);
    try {
      GenericTestUtils.waitFor(() -> {
        try {
          return !fs.exists(keyPath);
        } catch (IOException e) {
          LOG.error("Checking a key existence failed", e);
          Assert.fail("Checking a key existence failed");
          return false;
        }
      }, 300, WAIT_FOR_MILLIS);
      Assert.fail(keyPath + " is not supposed to be deleted by a disabled rule");
    } catch (TimeoutException e) {
      // Do nothing, this is expected.
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testExpiredKeysMultipleBuckets() throws IOException {
    List<Path> paths = Arrays.asList(
        new Path("/s3v/spark/logs/log1.txt"),
        new Path("/s3v/spark/backup/backup1.tar.gz"),
        new Path("/s3v/presto/logs/log2.txt"),
        new Path("/s3v/presto/data/part1"),
        new Path("/s3v/presto/data/part2")
    );

    for (Path path: paths) {
      ContractTestUtils.touch(fs, path);
    }

    Assert.assertTrue("One key or more is missing", allKeysExist(
        paths));

    try {
      GenericTestUtils.waitFor(() -> {
        try {
          return !keyExist(paths);
        } catch (IOException e) {
          LOG.error("Checking a key existence failed", e);
          Assert.fail("Checking a key existence failed");
          return false;
        }
      }, 300, WAIT_FOR_MILLIS);
      boolean aKeyExisted = keyExist(paths);
      Assert.assertFalse("Expected all keys to be deleted, found a " +
          "key or more existed", aKeyExisted);
    } catch (TimeoutException | InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testMixedKeysMultipleBuckets()
      throws IOException, InterruptedException, TimeoutException {
    if (retentionManager instanceof RetentionManagerImpl) {
      ((RetentionManagerImpl)retentionManager).setEnabled(false);
    }
    retentionManager.stop();
    GenericTestUtils.waitFor(() -> !retentionManager.status().getIsRunning(),
        100, WAIT_FOR_MILLIS);
    List<Path> paths = Arrays.asList(
        // Expired.
        new Path("/s3v/spark/logs/log1.txt"),
        new Path("/s3v/spark/backup/backup1.tar.gz"),
        new Path("/s3v/presto/logs/log2.txt"),
        new Path("/s3v/presto/data/part1"),
        new Path("/s3v/presto/data/part2"),
        // Unexpired.
        new Path("/s3v/spark/utils.jar"),
        new Path("/s3v/mapr/logs/log.txt")
    );

    List<Path> expiredKeys = paths.subList(0, 5);
    List<Path> unexpiredKeys = paths.subList(5, paths.size());

    for (Path path: paths) {
      ContractTestUtils.touch(fs, path);
    }

    Assert.assertTrue("One key or more is missing", allKeysExist(
        paths));

    if (retentionManager instanceof RetentionManagerImpl) {
      ((RetentionManagerImpl)retentionManager).setEnabled(true);
    }
    retentionManager.start();

    try {
      GenericTestUtils.waitFor(() -> {
        try {
          return !keyExist(expiredKeys);
        } catch (IOException e) {
          LOG.error("Checking a key existence failed", e);
          Assert.fail("Checking a key existence failed");
          return false;
        }
      }, 300, WAIT_FOR_MILLIS);
      Assert.assertFalse("Expected these keys to be deleted, found a " +
          "key or more existed", keyExist(expiredKeys));
      Assert.assertTrue("Expected these keys to remain", allKeysExist(
          unexpiredKeys));
    } catch (TimeoutException | InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  private boolean keyExist(List<Path> paths) throws IOException {
    for (Path path: paths) {
      if (fs.exists(path)) {
        LOG.error("***************** {}", path);
        return true;
      }
    }
    return false;
  }

  private boolean allKeysExist(List<Path> paths) throws IOException {
    for (Path path: paths) {
      if (!fs.exists(path)) {
        return false;
      }
    }
    return true;
  }

  /* Helper methods */
  private static List<OmLifecycleConfiguration> getLifeCycleList() {
    List<OmLifecycleConfiguration> lifecycles = new ArrayList<>();

    Instant now = Instant.now();
    Instant weekAgo = now.minus(7, ChronoUnit.DAYS);
    Instant weekLater = now.plus(7, ChronoUnit.DAYS);

    // everything in spark expires one week later
    // /logs expires one week ago
    // /backup expires one week ago
    OmLifecycleConfiguration lcc1 = new OmLifecycleConfiguration.Builder()
        .setOwner(owner)
        .setBucket("spark")
        .setVolume("s3v")
        .addRule(getRule("spark expiration after " + instantToDate(
            weekLater), true, null, null, weekLater.toString()))
        .addRule(getRule("spark logs expiration after " + instantToDate(
            weekAgo), true, "logs/", null, weekAgo.toString()))
        .addRule(getRule("spark backup expiration after " + instantToDate(
            weekAgo), true, null, "backup/", weekAgo.toString()))
        .build();
    lifecycles.add(lcc1);

    OmLifecycleConfiguration lcc2 = new OmLifecycleConfiguration.Builder()
        .setOwner(owner)
        .setVolume("s3v")
        .setBucket("mapr")
        .addRule(getRule("mapr expiration after " + instantToDate(weekAgo),
            false, null, null, weekAgo.toString()))
        .build();
    lifecycles.add(lcc2);

    OmLifecycleConfiguration lcc3 = new OmLifecycleConfiguration.Builder()
        .setOwner(owner)
        .setVolume("s3v")
        .setBucket("presto")
        .addRule(getRule("presto expiration after " + instantToDate(
            weekAgo), true, null, null, weekAgo.toString()))
        .build();
    lifecycles.add(lcc3);

    return lifecycles;
  }

  private static String instantToDate(Instant instant) {
    // 2023-01-01T....
    // We are interested only in first 10 chars.
    return instant.toString().substring(0, 10);
  }

  private static OmLCRule getRule(String title, boolean enabled, String prefix,
      String filterPrefix, String expDate) {
    OmLCRule.Builder builder = new OmLCRule.Builder()
        .setEnabled(enabled)
        .setPrefix(prefix);

    if (title != null) {
      builder.setId(title);
    }

    if (expDate != null) {
      builder.setExpiration(new OmLCExpiration.Builder()
          .setDate(expDate)
          .build());
    }

    if (filterPrefix != null) {
      builder.setFilter(new OmLCFilter.Builder()
          .setPrefix(filterPrefix)
          .build());
    }

    return builder.build();
  }

}

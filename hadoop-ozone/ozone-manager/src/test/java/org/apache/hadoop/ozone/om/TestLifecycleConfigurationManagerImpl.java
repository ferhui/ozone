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
package org.apache.hadoop.ozone.om;

import com.google.common.base.Optional;
import com.google.common.collect.ImmutableMap;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.server.ServerUtils;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;
import org.apache.hadoop.ozone.om.helpers.OmLCRule;
import org.apache.hadoop.ozone.om.helpers.OmLCFilter;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleConfiguration;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.helpers.OmLifecycleRuleAndOperator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Testing class for lifecycle configuration manager implementation.
 */
public class TestLifecycleConfigurationManagerImpl {
  private static final String VOLUME_NAME = "s3v";
  private static final String OWNER_NAME = "owner";

  @TempDir
  public Path folder;

  private OzoneConfiguration createNewTestPath() throws IOException {
    OzoneConfiguration conf = new OzoneConfiguration();
    File newFolder = folder.toFile();
    if (!newFolder.exists()) {
      Assertions.assertTrue(newFolder.mkdirs());
    }
    ServerUtils.setOzoneMetaDirPath(conf, newFolder.toString());
    return conf;
  }

  private OmMetadataManagerImpl createVol() throws Exception {
    OzoneConfiguration conf = createNewTestPath();
    OzoneManager ozoneManager = Mockito.mock(OzoneManager.class);
    OmMetadataManagerImpl metaMgr = new OmMetadataManagerImpl(conf, ozoneManager);
    OMRequestTestUtils.addVolumeToDB(VOLUME_NAME, OWNER_NAME, metaMgr);

    return metaMgr;
  }

  private OmMetadataManagerImpl createBucket(String bucketName)
      throws Exception {
    OmMetadataManagerImpl metaMgr = createVol();
    OmBucketInfo.Builder builder = OmBucketInfo.newBuilder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(bucketName)
        .setOwner(OWNER_NAME);

    OMRequestTestUtils.addBucketToDB(metaMgr, builder);

    return metaMgr;
  }

  private OmLifecycleConfiguration createLifecycleConfiguration(
      String bucketName, String owner, List<OmLCRule> rules) {

    return new OmLifecycleConfiguration.Builder()
        .setVolume(VOLUME_NAME)
        .setBucket(bucketName)
        .setOwner(owner)
        .setRules(rules)
        .build();
  }

  private OmLCRule createLCRule(String id, boolean isEnabled, String prefix,
      String filterPrefix, String expireDate, int expireDays) {
    OmLCRule.Builder builder = getBaseOmLcRuleBuilder(id, isEnabled, prefix, expireDate, expireDays);

    if (StringUtils.isNotBlank(filterPrefix)) {
      builder.setFilter(new OmLCFilter.Builder()
          .setPrefix(filterPrefix)
          .build());
    }

    return builder.build();
  }

  private OmLifecycleRuleAndOperator createLCROmAndOperator(
      String prefix, Map<String, String> tags) {
    OmLifecycleRuleAndOperator.Builder builder = new OmLifecycleRuleAndOperator.Builder();
    builder.setTags(tags).setPrefix(prefix);
    return builder.build();
  }

  private OmLCFilter createLCFilter(String prefix, Pair<String, String> tag,
      OmLifecycleRuleAndOperator andOperator) {
    OmLCFilter.Builder builder = new OmLCFilter.Builder();
    builder.setPrefix(prefix);
    if (tag != null) {
      builder.setTag(tag.getKey(), tag.getValue());
    }
    builder.setAndOperator(andOperator);
    return builder.build();
  }

  private OmLCRule createLCRule(String id, boolean isEnabled, String prefix, String expireDate,
      int expireDays, OmLCFilter omLCFilter) {
    OmLCRule.Builder builder = getBaseOmLcRuleBuilder(id, isEnabled, prefix, expireDate, expireDays);

    if (omLCFilter != null) {
      builder.setFilter(omLCFilter);
    }

    return builder.build();
  }

  private OmLCRule.Builder getBaseOmLcRuleBuilder(String id, boolean isEnabled, String prefix,
      String expireDate, int expireDays) {
    OmLCRule.Builder builder = new OmLCRule.Builder()
        .setEnabled(isEnabled)
        .setPrefix(prefix);

    if (StringUtils.isNotBlank(id)) {
      builder.setId(id);
    }

    if (expireDays > 0 || StringUtils.isNotBlank(expireDate)) {
      builder.setExpiration(new OmLCExpiration.Builder()
          .setDays(expireDays)
          .setDate(expireDate)
          .build());
    }
    return builder;
  }

  @Test
  public void testGetNonExistentLifecycleConfiguration() throws Exception {
    OmMetadataManagerImpl metaMgr = createVol();
    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);

    OMException thrown = Assertions.assertThrows(OMException.class,
        () -> deleteLifecycleConfiguration("testbucket", lccm, metaMgr),
        "Expected LIFECYCLE_CONFIGURATION_NOT_FOUND exception");

    assertEquals(thrown.getMessage(), "Lifecycle configuration not found");
    assertEquals(LIFECYCLE_CONFIGURATION_NOT_FOUND, thrown.getResult());
  }

  @Test
  public void testCreateLifecycleConfigurationWithNoBucket()
      throws Exception {
    OmMetadataManagerImpl metaMgr = createVol();

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);

    List<OmLCRule> rules = new ArrayList<>();
    rules.add(createLCRule(null, true, "prefix/", "", "", 30));
    OmLifecycleConfiguration lcc = createLifecycleConfiguration(
        "testbucket", "owner", rules);

    OMException thrown = Assertions.assertThrows(OMException.class,
        () -> addLifecycleConfigurationToDB(lcc, lccm, metaMgr),
        "Expected BUCKET_NOT_FOUND exception");

    assertEquals("Bucket doesn't exist", thrown.getMessage());
    assertEquals(BUCKET_NOT_FOUND, thrown.getResult());
  }

  @Test
  public void testCreateLifecycleConfigurationInvalidOwner()
      throws Exception {
    String bucketName = "testbucket";
    OmMetadataManagerImpl metaMgr = createBucket(bucketName);

    List<OmLCRule> rules = new ArrayList<>();
    rules.add(createLCRule("", true, "prefix/", "", "", 30));
    OmLifecycleConfiguration lcc = createLifecycleConfiguration(
        bucketName, "distinctowner", rules);

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);

    OMException thrown = Assertions.assertThrows(OMException.class,
        () -> addLifecycleConfigurationToDB(lcc, lccm, metaMgr),
        "Expected lifecycle configuration owner is mismatching " +
        "the buckets owner");

    assertEquals("Owner is not matching the buckets' owner",
        thrown.getMessage());
    assertEquals(USER_MISMATCH, thrown.getResult());
  }

  @Test
  public void testCreateLifecycleConfigurationEmptyOwner() throws Exception {
    String bucketName = "testbucket";
    OmMetadataManagerImpl metaMgr = createBucket(bucketName);

    List<OmLCRule> rules = new ArrayList<>();
    rules.add(createLCRule("", true, "prefix/", "", "", 30));
    OmLifecycleConfiguration lcc = createLifecycleConfiguration(
        bucketName, "", rules);

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);

    OMException thrown = Assertions.assertThrows(OMException.class,
        () -> addLifecycleConfigurationToDB(lcc, lccm, metaMgr),
        "Expected invalid lifecycle configuration");

    assertEquals("Lifecycle configuration is not valid",
        thrown.getMessage());
    assertEquals(INVALID_REQUEST, thrown.getResult());
  }

  @Test
  public void testCreateLifecycleConfigurationEmptyRules() throws Exception {
    String bucketName = "testbucket";
    OmMetadataManagerImpl metaMgr = createBucket(bucketName);

    OmLifecycleConfiguration lcc = createLifecycleConfiguration(
        bucketName, OWNER_NAME, new ArrayList<>());

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);

    OMException thrown = Assertions.assertThrows(OMException.class,
        () -> addLifecycleConfigurationToDB(lcc, lccm, metaMgr),
        "Expected invalid lifecycle configuration");

    assertEquals("Lifecycle configuration is not valid",
        thrown.getMessage());
    assertEquals(INVALID_REQUEST, thrown.getResult());
  }

  @Test
  public void testCreateLifecycleConfigurationExceedingMaxRules()
      throws Exception {
    String bucketName = "testbucket";
    OmMetadataManagerImpl metaMgr = createBucket(bucketName);

    List<OmLCRule> rules = new ArrayList<>();
    for (int i = 0; i < OmLifecycleConfiguration.LC_MAX_RULES + 1; i++){
      rules.add(createLCRule("ruleId", true, "prefix/", "", "", 30));
    }

    OmLifecycleConfiguration lcc = createLifecycleConfiguration(
        bucketName, OWNER_NAME, rules);

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);

    OMException thrown = Assertions.assertThrows(OMException.class,
        () -> addLifecycleConfigurationToDB(lcc, lccm, metaMgr),
        "Expected invalid lifecycle configuration");

    assertEquals("Lifecycle configuration is not valid",
        thrown.getMessage());
    assertEquals(INVALID_REQUEST, thrown.getResult());
  }


  @Test
  public void testCreateLifecycleConfigurationDuplicatedRules()
      throws Exception {
    String bucketName = "testbucket";
    OmMetadataManagerImpl metaMgr = createBucket(bucketName);

    List<OmLCRule> rules = new ArrayList<>();
    rules.add(createLCRule("ruleId", true, "prefix/", "", "", 30));
    rules.add(createLCRule("ruleId", true, "prefix/", "", "", 30));
    OmLifecycleConfiguration lcc = createLifecycleConfiguration(
        bucketName, OWNER_NAME, rules);

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);

    OMException thrown = Assertions.assertThrows(OMException.class,
        () -> addLifecycleConfigurationToDB(lcc, lccm, metaMgr),
        "Expected invalid lifecycle configuration");

    assertEquals("Lifecycle configuration is not valid",
        thrown.getMessage());
    assertEquals(INVALID_REQUEST, thrown.getResult());
  }

  @Test
  public void testCreateLifecycleConfigurationInvalidRule()
      throws Exception {
    String bucketName = "testbucket";
    OmMetadataManagerImpl metaMgr = createBucket(bucketName);

    byte[] ruleIDbytes = new byte[OmLCRule.LC_ID_MAX_LENGTH + 1];
    Arrays.fill(ruleIDbytes, (byte)'a');
    String ruleID = new String(ruleIDbytes);
    List<OmLCRule> rules = new ArrayList<>();
    rules.add(createLCRule(ruleID, true, "prefix/", "", "", 30));
    OmLifecycleConfiguration lcc = createLifecycleConfiguration(
        bucketName, OWNER_NAME, rules);

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);

    OMException thrown = Assertions.assertThrows(OMException.class,
        () -> addLifecycleConfigurationToDB(lcc, lccm, metaMgr),
        "Expected invalid lifecycle configuration");

    assertEquals("Lifecycle configuration is not valid",
        thrown.getMessage());
    assertEquals(INVALID_REQUEST, thrown.getResult());
  }

  @Test
  public void testCreateLifecycleConfiguration()
      throws Exception {
    String bucketName = "testbucket";
    OmMetadataManagerImpl metaMgr = createBucket(bucketName);

    List<OmLCRule> rules = new ArrayList<>();
    rules.add(createLCRule("", true, "prefix/", "", "", 30));
    OmLifecycleConfiguration lcc = createLifecycleConfiguration(
        bucketName, OWNER_NAME, rules);

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);
    addLifecycleConfigurationToDB(lcc, lccm, metaMgr);

    OmLifecycleConfiguration lifecycleConfiguration =
        lccm.getLifecycleConfiguration(VOLUME_NAME, bucketName);
    assertNotNull(lifecycleConfiguration);
    assertEquals(OWNER_NAME,
        lifecycleConfiguration.getOwner(), "Expected different owner name");
    assertEquals(bucketName,
        lifecycleConfiguration.getBucket(), "Expected bucket: " + bucketName);
  }

  @Test
  public void testCreatePrefixMultiTagsLifecycleConfiguration()
      throws Exception {
    String bucketName = "testbucket";
    OmMetadataManagerImpl metaMgr = createBucket(bucketName);
    // Create Lifecycle
    List<OmLCRule> rules = new ArrayList<>();
    Map<String, String> tags = ImmutableMap.of("key1", "value1", "key2", "value2");
    String prefix = "key-prefix";
    OmLifecycleRuleAndOperator andOperator = createLCROmAndOperator("key-prefix", tags);
    OmLCFilter omLCFilter = createLCFilter(null, null, andOperator);
    rules.add(createLCRule("", true, null, "", 30, omLCFilter));
    // Put to OM
    OmLifecycleConfiguration lcc = createLifecycleConfiguration(
        bucketName, OWNER_NAME, rules);
    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);
    addLifecycleConfigurationToDB(lcc, lccm, metaMgr);
    // Get Lifecycle
    OmLifecycleConfiguration lcc1 =
        lccm.getLifecycleConfiguration(VOLUME_NAME, bucketName);
    assertNotNull(lcc1);
    assertEquals("Expected different owner name", OWNER_NAME,
        lcc1.getOwner());
    assertEquals("Expected bucket: " + bucketName, bucketName,
        lcc1.getBucket());
    // Check Rule
    assertNotNull(lcc1.getRules());
    assertNotNull(lcc1.getRules().get(0));
    assertNull(lcc1.getRules().get(0).getPrefix());
    // Check Filter
    OmLCFilter omLCFilter1 = lcc1.getRules().get(0).getFilter();
    assertNotNull(omLCFilter1);
    assertNull(omLCFilter1.getTag());
    assertNull(omLCFilter1.getPrefix());
    // Check AndOperator
    assertNotNull(omLCFilter1.getAndOperator());
    assertEquals(tags, omLCFilter1.getAndOperator().getTags());
    assertEquals(prefix, omLCFilter1.getAndOperator().getPrefix());
  }

  @Test
  public void testDeleteNonExistentLifecycleConfiguration()
      throws Exception {
    OmMetadataManagerImpl metaMgr = createVol();

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);

    OMException thrown = Assertions.assertThrows(OMException.class,
        () -> deleteLifecycleConfiguration("testbucket", lccm, metaMgr),
        "Expected LIFECYCLE_CONFIGURATION_NOT_FOUND exception");

    assertEquals("Lifecycle configuration not found",
        thrown.getMessage());
    assertEquals(LIFECYCLE_CONFIGURATION_NOT_FOUND, thrown.getResult());
  }

  @Test
  public void testDeleteLifecycleConfiguration()
      throws Exception {
    String bucketName = "testbucket";
    OmMetadataManagerImpl metaMgr = createBucket(bucketName);

    List<OmLCRule> rules = new ArrayList<>();
    rules.add(createLCRule("", true, "prefix/", "", "", 30));
    OmLifecycleConfiguration lcc = createLifecycleConfiguration(
        bucketName, OWNER_NAME, rules);

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);
    addLifecycleConfigurationToDB(lcc, lccm, metaMgr);

    OmLifecycleConfiguration lifecycleConfiguration =
        lccm.getLifecycleConfiguration(VOLUME_NAME, bucketName);
    assertNotNull(lifecycleConfiguration);
    assertEquals(OWNER_NAME, lifecycleConfiguration.getOwner(), "Expected different owner name");
    assertEquals(bucketName, lifecycleConfiguration.getBucket(), "Expected bucket: " + bucketName);

    deleteLifecycleConfiguration(bucketName, lccm, metaMgr);

    OMException thrown = Assertions.assertThrows(OMException.class,
        () -> lccm.getLifecycleConfiguration(VOLUME_NAME, bucketName),
        "Expected LIFECYCLE_CONFIGURATION_NOT_FOUND exception");

    assertEquals("Lifecycle configuration not found",
        thrown.getMessage());
    assertEquals(LIFECYCLE_CONFIGURATION_NOT_FOUND, thrown.getResult());
  }

  @Test
  public void testOverwriteLifecycleConfiguration() throws Exception {
    String bucketName = "testbucket";
    OmMetadataManagerImpl metaMgr = createBucket(bucketName);

    List<OmLCRule> rules1 = new ArrayList<>();
    rules1.add(createLCRule("", true, "prefix/", "", "", 30));
    OmLifecycleConfiguration lcc1 = createLifecycleConfiguration(
        bucketName, OWNER_NAME, rules1);

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);
    addLifecycleConfigurationToDB(lcc1, lccm, metaMgr);

    OmLifecycleConfiguration lifecycleConfiguration1 =
        lccm.getLifecycleConfiguration(VOLUME_NAME, bucketName);
    assertNotNull(lifecycleConfiguration1);
    assertEquals(OWNER_NAME, lifecycleConfiguration1.getOwner(), "Expected different owner name");
    assertEquals(bucketName, lifecycleConfiguration1.getBucket(), "Expected bucket: " + bucketName);
    assertEquals(1, lifecycleConfiguration1.getRules().size(), "Expected rules list of size 1");

    // Overwrite same lifecycle configuration with different rules.
    List<OmLCRule> rules2 = new ArrayList<>();
    rules2.add(createLCRule("", true, "spark/", "", "", 30));
    rules2.add(createLCRule("", true, "mapr/", "", "", 30));
    OmLifecycleConfiguration lcc2 = createLifecycleConfiguration(
        bucketName, OWNER_NAME, rules2);

    addLifecycleConfigurationToDB(lcc2, lccm, metaMgr);

    OmLifecycleConfiguration lifecycleConfiguration2 =
        lccm.getLifecycleConfiguration(VOLUME_NAME, bucketName);
    assertNotNull(lifecycleConfiguration2);
    assertEquals(OWNER_NAME, lifecycleConfiguration2.getOwner(), "Expected different owner name");
    assertEquals(bucketName, lifecycleConfiguration2.getBucket(), "Expected bucket: " + bucketName);
    assertEquals(2, lifecycleConfiguration2.getRules().size(), "Expected rules list of size 2");
  }

  @Test
  public void testListLifecycleConfigurations() throws Exception {
    // list with max key = 0
    String bucketNameBase = "testbucket";
    OmMetadataManagerImpl metaMgr = createVol();

    OMRequestTestUtils.addBucketToDB(metaMgr,
        OmBucketInfo.newBuilder()
        .setVolumeName(VOLUME_NAME)
        .setBucketName(bucketNameBase)
        .setOwner(OWNER_NAME)
    );

    LifecycleConfigurationManager lccm = new LifecycleConfigurationManagerImpl(
        metaMgr);

    List<OmLifecycleConfiguration> result1 = lccm.listLifecycleConfigurations(
        "", "", 0);
    assertEquals(0, result1.size(), "Expected empty lifecycle configurations list");

    // list with iterator
    List<OmLCRule> rules = new ArrayList<>();
    rules.add(createLCRule("", true, "prefix/", "", "", 30));

    for (int i = 0; i < 50; i++) {
      String bucketName = bucketNameBase + i;

      OmBucketInfo.Builder builder = OmBucketInfo.newBuilder()
          .setVolumeName(VOLUME_NAME)
          .setBucketName(bucketName)
          .setOwner(OWNER_NAME);
      OMRequestTestUtils.addBucketToDB(metaMgr, builder);

      OmLifecycleConfiguration lcc = new OmLifecycleConfiguration.Builder()
          .setVolume(VOLUME_NAME)
          .setBucket(bucketName)
          .setOwner(OWNER_NAME)
          .setRules(rules)
          .build();
      addLifecycleConfigurationToDB(lcc, lccm, metaMgr);
    }
    // Don't overwrite existing lifecycles.
    String anotherUserName = "anotherowner";
    for (int i = 51; i <= 60; i++) {
      String bucketName = bucketNameBase + i;

      OmBucketInfo.Builder builder = OmBucketInfo.newBuilder()
          .setVolumeName(VOLUME_NAME)
          .setBucketName(bucketName)
          .setOwner(anotherUserName);
      OMRequestTestUtils.addBucketToDB(metaMgr, builder);

      OmLifecycleConfiguration lcc = new OmLifecycleConfiguration.Builder()
          .setVolume(VOLUME_NAME)
          .setBucket(bucketName)
          .setOwner(anotherUserName)
          .setRules(rules)
          .build();
      addLifecycleConfigurationToDB(lcc, lccm, metaMgr);
    }

    // 60 lifecycles added.
    verifyListLifecycleConfigurations("", 10, 60, lccm);

    // list with owner
    verifyListLifecycleConfigurations(OWNER_NAME, 10, 50, lccm);
    verifyListLifecycleConfigurations(anotherUserName, 10, 10, lccm);
  }

  private void verifyListLifecycleConfigurations(String owner, int maxKeys,
      int expectedSize, LifecycleConfigurationManager lccm) throws Exception {
    Set<String> lifecyclesKeys = new HashSet<>();

    // Will be used to verify there is no duplicated entries.
    int count = 0;

    String startKey = "";
    for (int i = 0; i < 6; i++) {
      List<OmLifecycleConfiguration> result = lccm.listLifecycleConfigurations(
          owner, startKey, maxKeys);
      count += result.size();

      if (result.isEmpty()) {
        break;
      }

      lifecyclesKeys.addAll(result.stream().map(
          OmLifecycleConfiguration::getBucket).collect(
          Collectors.toList()));

      // startKey should follow volume/bucket format.
      startKey = result.get(result.size() - 1).getFormattedKey();
    }

    assertEquals(expectedSize, lifecyclesKeys.size(), "Expected lifecycles count (no duplicates): " +
        expectedSize);
    assertEquals(expectedSize, count, "Expected no duplicated entries");
    List<OmLifecycleConfiguration> result = lccm.listLifecycleConfigurations(
        owner, startKey, 10);
    assertEquals(0, result.size(), "Expected empty lifecycle configurations list");
  }


  /**
   * Adds a new lifecycle configuration to the db and the cache.
   */
  private void addLifecycleConfigurationToDB(OmLifecycleConfiguration lcc,
      LifecycleConfigurationManager lccm, OMMetadataManager omMetadataManager)
      throws IOException {
    lccm.createLifecycleConfiguration(lcc);
    String bucketKey = omMetadataManager.getBucketKey(VOLUME_NAME,
        lcc.getBucket());

    omMetadataManager.getLifecycleConfigurationsTable().addCacheEntry(
        new CacheKey<>(bucketKey), new CacheValue<>(Optional.of(lcc), 1L)
    );
  }

  /**
   * Deletes a lifecycle configuration from the db and the cache.
   */
  private void deleteLifecycleConfiguration(String bucketName,
      LifecycleConfigurationManager lccm, OMMetadataManager omMetadataManager)
      throws IOException {
    lccm.deleteLifecycleConfiguration(VOLUME_NAME, bucketName);
    String key = omMetadataManager.getBucketKey(VOLUME_NAME, bucketName);

    omMetadataManager.getLifecycleConfigurationsTable().addCacheEntry(
        new CacheKey<>(key), new CacheValue<>(Optional.absent(), 2L));
  }
}

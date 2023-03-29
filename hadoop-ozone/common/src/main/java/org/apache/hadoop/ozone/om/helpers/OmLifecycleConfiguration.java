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
package org.apache.hadoop.ozone.om.helpers;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleRule;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleConfiguration;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * A class that encapsulates lifecycle configuration.
 */
public class OmLifecycleConfiguration {
  public static final int LC_MAX_RULES = 1000;
  private String volume;
  private String bucket;
  private String owner;
  private long creationTime;
  private List<OmLCRule> rules;

  OmLifecycleConfiguration(String volume, String bucket, String owner,
       List<OmLCRule> rules) {
    this.volume = volume;
    this.bucket = bucket;
    this.owner = owner;
    this.rules = rules;
  }

  OmLifecycleConfiguration(String volume, String bucket, String owner,
      long creationTime, List<OmLCRule> rules) {
    this(volume, bucket, owner, rules);
    this.creationTime = creationTime;
  }

  public List<OmLCRule> getRules() {
    return rules;
  }

  public void setRules(List<OmLCRule> rules) {
    this.rules = rules;
  }

  public String getBucket() {
    return bucket;
  }

  public void setBucket(String bucket) {
    this.bucket = bucket;
  }

  public String getOwner() {
    return owner;
  }

  public void setOwner(String owner) {
    this.owner = owner;
  }

  public String getVolume() {
    return volume;
  }

  public void setVolume(String volume) {
    this.volume = volume;
  }

  public long getCreationTime() {
    return creationTime;
  }

  public void setCreationTime(long creationTime) {
    this.creationTime = creationTime;
  }

  public boolean isValid() {
    // TODO: consider refactor and raise different exception based on the issue.
    if (StringUtils.isBlank(volume)) {
      return false;
    }

    if (StringUtils.isBlank(bucket)) {
      return false;
    }

    if (StringUtils.isBlank(owner)) {
      return false;
    }

    if (rules.isEmpty() || rules.size() > LC_MAX_RULES) {
      return false;
    }

    if (!hasNoDuplicateID()) {
      return false;
    }

    if (rules.stream().anyMatch(r -> !r.isValid())) {
      return false;
    }

    return true;
  }

  private boolean hasNoDuplicateID() {
    return rules.size() == rules.stream()
        .map(OmLCRule::getId)
        .collect(Collectors.toSet())
        .size();
  }

  public Builder toBuilder() {
    return new Builder()
        .setVolume(volume)
        .setBucket(this.bucket)
        .setOwner(this.owner)
        .setCreationTime(this.creationTime)
        .setRules(this.rules);
  }

  @Override
  public String toString() {
    return "OmLifecycleConfiguration{" +
        "volume='" + volume + '\'' +
        "bucket='" + bucket + '\'' +
        ", owner='" + owner + '\'' +
        '}';
  }

  public OmLifecycleConfiguration copyObject() {
    return new Builder()
        .setVolume(volume)
        .setBucket(bucket)
        .setOwner(owner)
        .setRules(rules)
        .setCreationTime(creationTime)
        .build();
  }

  public LifecycleConfiguration getProtobuf() {
    List<LifecycleRule> rulesProtoBuf = rules.stream()
        .map(OmLCRule::getProtobuf)
        .collect(Collectors.toList());

    LifecycleConfiguration.Builder b = LifecycleConfiguration.newBuilder()
        .setVolume(volume)
        .setBucket(bucket)
        .setOwner(owner)
        .setCreationTime(creationTime)
        .addAllRules(rulesProtoBuf);

    return b.build();
  }

  /**
   * Returns formatted key to be used as prevKey when listing lifecycle
   * configurations.
   * @return volume/bucket
   */
  public String getFormattedKey() {
    return volume + "/" + bucket;
  }

  public static OmLifecycleConfiguration getFromProtobuf(
      LifecycleConfiguration lifecycleConfiguration) {
    List<OmLCRule> rulesList = lifecycleConfiguration
        .getRulesList()
        .stream()
        .map(OmLCRule::getFromProtobuf)
        .collect(Collectors.toList());

    Builder builder = new Builder()
        .setVolume(lifecycleConfiguration.getVolume())
        .setBucket(lifecycleConfiguration.getBucket())
        .setOwner(lifecycleConfiguration.getOwner())
        .setCreationTime(lifecycleConfiguration.getCreationTime())
        .setRules(rulesList);

    return builder.build();
  }

  public Map<String, String> toAuditMap() {
    Map<String, String> auditMap = new LinkedHashMap<>();
    auditMap.put(OzoneConsts.VOLUME, this.volume);
    auditMap.put(OzoneConsts.BUCKET, this.bucket);
    auditMap.put(OzoneConsts.OWNER, this.owner);

    return auditMap;
  }

  /**
   * Builder of OmLifecycleConfiguration.
   */
  public static class Builder {
    private String volume;
    private String bucket;
    private String owner;
    private long creationTime;
    private List<OmLCRule> rules;

    public Builder() {
      this.volume = "";
      this.bucket = "";
      this.owner = "";
      this.rules = new ArrayList<>();
    }

    public Builder setVolume(String volumeName) {
      this.volume = volumeName;
      return this;
    }

    public Builder setBucket(String bucketName) {
      this.bucket = bucketName;
      return this;
    }

    public Builder setOwner(String ownerName) {
      this.owner = ownerName;
      return this;
    }

    public Builder setCreationTime(long ctime) {
      this.creationTime = ctime;
      return this;
    }

    public Builder addRule(OmLCRule rule) {
      this.rules.add(rule);
      return this;
    }

    public Builder setRules(List<OmLCRule> lcRules) {
      this.rules = lcRules;
      return this;
    }

    public OmLifecycleConfiguration build() {
      return new OmLifecycleConfiguration(volume, bucket, owner, creationTime,
          rules);
    }
  }
}

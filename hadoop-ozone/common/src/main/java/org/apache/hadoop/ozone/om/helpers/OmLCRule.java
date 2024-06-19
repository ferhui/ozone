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

import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleRule;

/**
 * A class that encapsulates lifecycle rule.
 */
public class OmLCRule {
  // TODO: pull to another common-configurable location.
  public static final int LC_ID_LENGTH = 48;
  public static final int LC_ID_MAX_LENGTH = 255;

  private String id;
  private String prefix;
  private boolean enabled;
  private boolean isPrefixEnable;
  private boolean isTagEnable;
  // TODO: Implement other rule specifications (non-current-expiration,
  //  multipart-expiration,
  //  delete-marker-expiration).
  // current expiration
  private OmLCExpiration expiration;
  private OmLCFilter filter;

  OmLCRule(String id, String prefix, boolean enabled,
           OmLCExpiration expiration, OmLCFilter filter) {
    // Expiration is not required according to Amazon,
    // But in our case the rule consists of expiration only
    // Without it, the rule is useless.
    this.id = id;
    this.prefix = prefix;
    this.enabled = enabled;
    this.expiration = expiration;
    this.filter = filter;

    if (StringUtils.isEmpty(this.id)) {
      this.id = RandomStringUtils.randomAlphanumeric(LC_ID_LENGTH);
    }

    OmLifecycleRuleAndOperator andOperator = filter != null ? filter.getAndOperator() : null;

    if (prefix != null ||
        (filter != null && filter.getPrefix() != null) ||
        (andOperator != null && andOperator.getPrefix() != null)) {
      isPrefixEnable = true;
    }

    if ((filter != null && filter.getTag() != null) ||
        (andOperator != null && !andOperator.getTags().isEmpty())) {
      isTagEnable = true;
    }
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public String getPrefix() {
    return prefix;
  }

  public void setPrefix(String prefix) {
    this.prefix = prefix;
  }

  public boolean isEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  public OmLCExpiration getExpiration() {
    return expiration;
  }

  public void setExpiration(OmLCExpiration expiration) {
    this.expiration = expiration;
  }

  public OmLCFilter getFilter() {
    return filter;
  }

  public boolean isPrefixEnable() {
    return isPrefixEnable;
  }

  public boolean isTagEnable() {
    return isTagEnable;
  }

  public void setFilter(OmLCFilter filter) {
    this.filter = filter;
  }

  public void valid() throws OMException {
    if (id.length() > LC_ID_MAX_LENGTH) {
      throw new OMException("ID length should not exceed allowed limit of " + LC_ID_MAX_LENGTH,
          OMException.ResultCodes.INVALID_REQUEST);
    }

    if (expiration == null) {
      throw new OMException("At least one action needs to be specified in a rule.",
          OMException.ResultCodes.INVALID_REQUEST);
    }
    expiration.valid();

    if (prefix != null && filter != null) {
      throw new OMException("Filter and Prefix cannot be used together.",
          OMException.ResultCodes.INVALID_REQUEST);
    }

    if (filter != null) {
      filter.valid();
    }
  }

  public LifecycleRule getProtobuf() {
    LifecycleRule.Builder builder = LifecycleRule.newBuilder()
        .setId(id)
        .setEnabled(enabled);

    if (prefix != null) {
      builder.setPrefix(prefix);
    }

    if (expiration != null) {
      builder.setExpiration(expiration.getProtobuf());
    }

    if (filter != null) {
      builder.setFilter(filter.getProtobuf());
    }

    return builder.build();
  }

  public static OmLCRule getFromProtobuf(LifecycleRule lifecycleRule) {
    Builder builder = new Builder()
        .setEnabled(lifecycleRule.getEnabled());

    if (lifecycleRule.hasId()) {
      builder.setId(lifecycleRule.getId());
    }

    if (lifecycleRule.hasPrefix()) {
      builder.setPrefix(lifecycleRule.getPrefix());
    }

    if (lifecycleRule.hasExpiration()) {
      builder.setExpiration(
          OmLCExpiration.getFromProtobuf(lifecycleRule.getExpiration()));
    }

    if (lifecycleRule.hasFilter()) {
      builder.setFilter(OmLCFilter.getFromProtobuf(lifecycleRule.getFilter()));
    }

    return builder.build();
  }

  @Override
  public String toString() {
    return "OmLCRule{" +
            "id='" + id + '\'' +
            ", prefix='" + prefix + '\'' +
            ", enabled=" + enabled +
            '}';
  }

  /**
   * Builder of OmLCRule.
   */
  public static class Builder {
    private String id = "";
    private String prefix;
    private boolean enabled;
    // current expiration
    private OmLCExpiration expiration;
    private OmLCFilter filter;

    public Builder setId(String lcId) {
      this.id = lcId;
      return this;
    }

    public Builder setPrefix(String lcPrefix) {
      this.prefix = lcPrefix;
      return this;
    }

    public Builder setEnabled(boolean lcEnabled) {
      this.enabled = lcEnabled;
      return this;
    }

    public Builder setExpiration(OmLCExpiration lcExpiration) {
      this.expiration = lcExpiration;
      return this;
    }

    public Builder setFilter(OmLCFilter lcFilter) {
      this.filter = lcFilter;
      return this;
    }

    public OmLCFilter getFilter() {
      return filter;
    }

    public OmLCRule build() {
      return new OmLCRule(id, prefix, enabled, expiration, filter);
    }
  }
}

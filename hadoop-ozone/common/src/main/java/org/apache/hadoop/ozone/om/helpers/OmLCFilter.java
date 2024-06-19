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

import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleFilter;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleFilterTag;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LifecycleRuleAndOperator;

import javax.annotation.Nullable;
import java.util.stream.Collectors;

/**
 * A class that encapsulates lifecycle rule filter.
 * At the moment only prefix is supported in filter.
 */
public final class OmLCFilter {
  private final String prefix;
  private final Pair<String, String> tag;
  private final OmLifecycleRuleAndOperator andOperator;

  public OmLifecycleRuleAndOperator getAndOperator() {
    return andOperator;
  }


  private OmLCFilter(String prefix, Pair<String, String> tag,
      OmLifecycleRuleAndOperator andOperator) {
    this.prefix = prefix;
    this.andOperator = andOperator;
    this.tag = tag;
  }

  /**
   * Validates the OmLCFilter.
   * Ensures that only one of prefix, tag, or andOperator is set.
   * If the validation fails, an OMException is thrown.
   *
   * @throws OMException if the filter is invalid.
   */
  public void valid() throws OMException {
    boolean hasPrefix = prefix != null;
    boolean hasTag = tag != null;
    boolean hasAndOperator = andOperator != null;

    if ((hasPrefix && (hasTag || hasAndOperator)) || (hasTag && hasAndOperator)) {
      throw new OMException("Invalid lifecycle filter configuration: Only one of 'Prefix'," +
          " 'Tag', or 'AndOperator' should be specified.",
          OMException.ResultCodes.INVALID_REQUEST);
    }

    if (andOperator != null) {
      andOperator.valid();
    }
  }


  @Nullable
  public String getPrefix() {
    return prefix;
  }

  @Nullable
  public Pair<String, String> getTag() {
    return tag;
  }

  public LifecycleFilter getProtobuf() {
    LifecycleFilter.Builder filterBuilder = LifecycleFilter.newBuilder();
    if (prefix != null) {
      filterBuilder.setPrefix(prefix);
    }
    if (tag != null) {
      filterBuilder.setTag(LifecycleFilterTag.newBuilder()
          .setKey(tag.getKey())
          .setValue(tag.getValue())
          .build());
    }
    if (andOperator != null) {
      LifecycleRuleAndOperator.Builder andOpBuilder = LifecycleRuleAndOperator.newBuilder();
      if (andOperator.getTags() != null) {
        andOpBuilder.addAllTags(
            andOperator.getTags().entrySet().stream()
                .map(lcTag ->
                    LifecycleFilterTag.newBuilder()
                        .setKey(lcTag.getKey())
                        .setValue(lcTag.getValue())
                        .build())
                .collect(Collectors.toList()));
      }
      if (andOperator.getPrefix() != null) {
        andOpBuilder.setPrefix(andOperator.getPrefix());
      }
      filterBuilder.setAndOperator(andOpBuilder.build());
    }

    return filterBuilder.build();
  }

  public static OmLCFilter getFromProtobuf(LifecycleFilter lifecycleFilter) {
    OmLCFilter.Builder builder = new Builder();

    if (lifecycleFilter.hasPrefix()) {
      builder.setPrefix(lifecycleFilter.getPrefix());
    }
    if (lifecycleFilter.hasTag()) {
      builder.setTag(lifecycleFilter.getTag().getKey(), lifecycleFilter.getTag().getValue());
    }
    if (lifecycleFilter.hasAndOperator()) {
      OmLifecycleRuleAndOperator.Builder andOperator = new OmLifecycleRuleAndOperator.Builder();
      if (lifecycleFilter.getAndOperatorOrBuilder().hasPrefix()) {
        andOperator.setPrefix(lifecycleFilter.getAndOperator().getPrefix());
      }
      lifecycleFilter.getAndOperator().getTagsList().forEach(tag -> {
        andOperator.addTag(tag.getKey(), tag.getValue());
      });
      builder.setAndOperator(andOperator.build());
    }

    return builder.build();
  }

  @Override
  public String toString() {
    return "OmLCFilter{" +
            "prefix='" + prefix + '\'' +
            '}';
  }

  /**
   * Builder of OmLCFilter.
   */
  public static class Builder {
    private String prefix = null;
    private Pair<String, String> tag = null;
    private OmLifecycleRuleAndOperator andOperator = null;

    public Builder setAndOperator(OmLifecycleRuleAndOperator andOp) {
      this.andOperator = andOp;
      return this;
    }

    public Builder setPrefix(String lcPrefix) {
      this.prefix = lcPrefix;
      return this;
    }

    public Builder setTag(String key, String value) {
      this.tag = Pair.of(key, value);
      return this;
    }

    public OmLCFilter build() {
      return new OmLCFilter(prefix, tag, andOperator);
    }
  }

}

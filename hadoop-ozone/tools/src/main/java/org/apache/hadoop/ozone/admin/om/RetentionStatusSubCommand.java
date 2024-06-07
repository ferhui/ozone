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
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.apache.hadoop.ozone.admin.om;

import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.ozone.om.protocol.OzoneManagerProtocol;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.GetRetentionManagerStatusResponse;
import picocli.CommandLine;
import picocli.CommandLine.Command;

import java.io.IOException;
import java.io.PrintStream;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.Callable;

/**
 * Handler of ozone admin retention status command.
 */
@Command(
    name = "status",
    description = "Check Lifecycle Retention Server status",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class RetentionStatusSubCommand implements Callable<Void> {

  @CommandLine.ParentCommand
  private RetentionSubCommand parent;

  @CommandLine.Option(
      names = {"-id", "--service-id"},
      description = "Ozone Manager Service ID"
  )
  private String omServiceId;

  @CommandLine.Option(
      names = {"-host", "--service-host"},
      description = "Ozone Manager Host"
  )
  private String omHost;

  @CommandLine.Option(
      names = {"-r", "--readable-time"},
      description = "Display time in a human-readable format",
      defaultValue = "true"
  )
  private boolean readableTime;

  private static final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
      .withZone(ZoneId.systemDefault());

  @Override
  public Void call() throws Exception {
    OzoneManagerProtocol ozoneManagerClient =  parent.getParent().createOmClient(omServiceId, omHost, false);
    GetRetentionManagerStatusResponse retentionManagerStatus =
        ozoneManagerClient.getRetentionManagerStatus();
    output(retentionManagerStatus);
    return null;
  }

  protected void output(GetRetentionManagerStatusResponse status) throws IOException {
    PrintStream out = out();
    out.println("========================================");
    out.println("          Retention Manager Status");
    out.println("========================================");
    out.printf("IsEnabled: %s%n", status.getIsEnabled());
    out.printf("IsRunning: %s%n", status.getIsRunning());

    if (status.getCurrentRunStartTime() >= 0) {
      out.printf("CurrentRunStartTime: %s%n", formatTime(status.getCurrentRunStartTime()));
    }
    if (status.getLastRunStartTime() >= 0) {
      out.printf("LastRunStartTime: %s%n", formatTime(status.getLastRunStartTime()));
    }
    if (status.getLastRunEndTime() >= 0) {
      out.printf("LastRunEndTime: %s%n", formatTime(status.getLastRunEndTime()));
    }
    if (status.getNextRunStartTime() >= 0) {
      out.printf("NextRunStartTime: %s%n", formatTime(status.getNextRunStartTime()));
    }
    out.println("========================================");
  }

  private String formatTime(long epochMillis) {
    if (readableTime) {
      return TIME_FORMATTER.format(Instant.ofEpochMilli(epochMillis));
    } else {
      return String.valueOf(epochMillis);
    }
  }

  protected PrintStream out() {
    return System.out;
  }
}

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

package org.apache.hadoop.ozone.s3.endpoint;

import org.apache.hadoop.ozone.client.ObjectStoreStub;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.client.RpcClientStub;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.Arrays;
import java.util.List;

import static java.net.HttpURLConnection.*;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.ACCESS_DENIED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NO_SUCH_BUCKET;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.when;

/**
 * Testing for PutBucketLifecycleConfiguration.
 */
public class TestLifecycleConfigurationPut {
  private static List<String> buckets = Arrays.asList(
      "/s3v/bucket1",
      "/s3v/bucket2",
      "/s3v/bucket3"
  );

  private OzoneClient clientStub;
  private BucketEndpoint bucketEndpoint;

  @BeforeEach
  public void setup() throws Exception {
    //Create client stub and object store stub.
    ClientProtocol proxy = new RpcClientStub(buckets);
    ObjectStoreStub objectStoreStub = Mockito.mock(ObjectStoreStub.class);
    Mockito.when(objectStoreStub.getClientProxy()).thenReturn(proxy);
    clientStub = new OzoneClientStub(objectStoreStub);

    // Create HeadBucket and setClient to OzoneClientStub
    bucketEndpoint = Mockito.spy(BucketEndpoint.class);
    Mockito.when(bucketEndpoint.isLifecycleConfigurationEnabled()).thenReturn(
        true);
    bucketEndpoint.setClient(clientStub);
  }

  @Test
  public void testLifecycleConfigurationFailWithEmptyBody() throws Exception {
    try {
      bucketEndpoint.put("bucketname", null, "", null, null);
      fail();
    } catch (OS3Exception ex) {
      assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
      assertEquals(MALFORMED_XML.getCode(), ex.getCode());
    }
  }

  @Test
  public void testLifecycleConfigurationFailWithNonExistentBucket()
      throws Exception {
    try {
      bucketEndpoint.put("nonexistentbucket", null, "", null, getBody(true));
      fail();
    } catch (OS3Exception ex) {
      assertEquals(HTTP_NOT_FOUND, ex.getHttpCode());
      assertEquals(NO_SUCH_BUCKET.getCode(), ex.getCode());
    }
  }

  @Test
  public void testCreateInvalidLifecycleConfiguration() throws Exception {
    try {
      bucketEndpoint.put("bucket1", null, "", null, getBody(false));
      fail();
    } catch (OS3Exception ex) {
      assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
      assertEquals(INVALID_REQUEST.getCode(), ex.getCode());
    }
  }

  @Test
  public void testCreateInvalidExpirationDateLCC() throws Exception {
    try {
      String xml = ("<LifecycleConfiguration xmlns=\"http://s3.amazonaws" +
          ".com/doc/2006-03-01/\">" +
          "<Rule>" +
          "<ID>remove logs after 30 days</ID>" +
          "<Prefix>prefix/</Prefix>" +
          "<Status>Enabled</Status>" +
          "<Expiration><Date>2023-03-03</Date></Expiration>" +
          "</Rule>" +
          "</LifecycleConfiguration>");

      bucketEndpoint.put("bucket1", null, "", null,
          new ByteArrayInputStream(xml.getBytes()));
      fail();
    } catch (OS3Exception ex) {
      assertEquals(HTTP_BAD_REQUEST, ex.getHttpCode());
      assertEquals(INVALID_REQUEST.getCode(), ex.getCode());
    }
  }

  @Test
  public void testCreateValidLifecycleConfiguration() throws Exception {
    Response r = bucketEndpoint.put("bucket1", null, "", null, getBody(true));
    assertEquals(HTTP_OK, r.getStatus());
  }

  @Test
  public void testCreateLifecycleConfigurationFailsWithNonBucketOwner()
      throws Exception {
    bucketEndpoint.createS3Bucket("bucket1");
    HttpHeaders httpHeaders = Mockito.mock(HttpHeaders.class);
    when(httpHeaders.getHeaderString("x-amz-expected-bucket-owner"))
        .thenReturn("anotheruser");

    try {
      bucketEndpoint.put("bucket1", null, "", httpHeaders, getBody(true));
      fail();
    } catch (OS3Exception ex) {
      assertEquals(HTTP_FORBIDDEN, ex.getHttpCode());
      assertEquals(ACCESS_DENIED.getCode(), ex.getCode());
    }
  }

  private static InputStream getBody(boolean isValid) {
    String xml = ("<LifecycleConfiguration xmlns=\"http://s3.amazonaws" +
        ".com/doc/2006-03-01/\">" +
        "<Rule>" +
        "<ID>remove logs after 30 days</ID>" +
        "<Prefix>prefix/</Prefix>" +
        "<Status>Enabled</Status>");

    if (isValid) {
      xml += "<Expiration><Days>30</Days></Expiration>";
    }

    xml += ("</Rule>" +
        "</LifecycleConfiguration>");

    return new ByteArrayInputStream(xml.getBytes());
  }
}

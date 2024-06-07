package org.apache.hadoop.ozone.om.retention;

import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.GetRetentionManagerStatusResponse;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Utility methods will be used in different test classes.
 */
public final class RetentionTestUtils {
  private RetentionTestUtils() {

  }

  static OmKeyInfo getKey(long modificationTime) {
    return getKey("", modificationTime);
  }

  static OmKeyInfo getKey(String keyName, long modificationTime, Map<String, String> tags) {
    return new OmKeyInfo.Builder()
        .setKeyName(keyName)
        .addAllTags(tags)
        .setModificationTime(modificationTime)
        .build();
  }

  static OmKeyInfo getKey(String keyName, long modificationTime) {
    return getKey(keyName, modificationTime, new HashMap<>());
  }

  static LCOpCurrentExpiration getExpirationAction(int days, String date) {
    OmLCExpiration expiration = new OmLCExpiration.Builder()
        .setDays(days)
        .setDate(date)
        .build();
    return new LCOpCurrentExpiration(null, expiration);
  }

  static class TestRetentionManager implements RetentionManager {
    private int deletedKeysCount = 0;

    @Override
    public void deleteKey(OmKeyInfo key) throws IOException {
      ++deletedKeysCount;
    }

    @Override
    public void start() {

    }

    @Override
    public void stop() {

    }

    @Override
    public GetRetentionManagerStatusResponse status() {
      return null;
    }

    public int getDeletedKeysCount() {
      return deletedKeysCount;
    }

    public void reset() {
      deletedKeysCount = 0;
    }
  }
}

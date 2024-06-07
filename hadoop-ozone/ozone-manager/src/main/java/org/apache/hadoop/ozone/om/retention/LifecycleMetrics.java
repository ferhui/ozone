package org.apache.hadoop.ozone.om.retention;

import org.apache.hadoop.hdds.annotation.InterfaceAudience;
import org.apache.hadoop.metrics2.MetricsCollector;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.annotation.Metric;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.Interns;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;
import org.apache.hadoop.metrics2.lib.MutableCounterLong;
import org.apache.hadoop.metrics2.lib.MutableGaugeLong;
import org.apache.hadoop.ozone.OzoneConsts;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * This class maintains Lifecycle related metrics.
 */
@InterfaceAudience.Private
@Metrics(about = "Lifecycle Metrics", context = OzoneConsts.OZONE)
public final class LifecycleMetrics {
  public static final String SOURCE_NAME =
      LifecycleMetrics.class.getSimpleName();
  private static final Map<String, Metrics> RETENTION_METRICS =
      new ConcurrentHashMap<>();
  private static volatile LifecycleMetrics instance;

  @Metric(about = "Total number of lifecycle configurations")
  private MutableGaugeLong lifecycleConfigurationCount;
  @Metric(about = "Maximum number of threads used for lifecycle processing")
  private MutableGaugeLong lifecycleMaxThreadCount;
  @Metric(about =
      "Current number of active threads used for lifecycle processing")
  private MutableGaugeLong lifecycleActiveThreadCount;

  private LifecycleMetrics() {}

  public static synchronized LifecycleMetrics create() {
    if (instance != null) {
      return instance;
    }
    return DefaultMetricsSystem.instance().register(
        SOURCE_NAME, "Lifecycle Metrics", new LifecycleMetrics());
  }

  /**
   * Create a new {@link Metrics} for bucket,
   * ensure that only one {@link Metrics}. is associated with each bucket.
   * @param bucket bucket name
   * @return
   */
  private static synchronized Metrics createBucketMetric(String bucket) {
    if (RETENTION_METRICS.get(bucket) == null) {
      RETENTION_METRICS.put(bucket, Metrics.create(bucket));
    }
    return RETENTION_METRICS.get(bucket);
  }

  static final class Metrics implements MetricsSource {
    private final String bucket;
    private MetricsRegistry registry;

    @Metric(about = "Total number of keys checked against lifecycle rules")
    private MutableCounterLong checkKeyCount;

    @Metric(about =
        "Total number of keys successfully processed by lifecycle prefix rules")
    private MutableCounterLong processKeyByPrefixSuccessCount;

    @Metric(about =
        "Total number of keys successfully processed by lifecycle tag rules")
    private MutableCounterLong processKeyByTagSuccessCount;

    @Metric(about =
        "Total number of times lifecycle rules are processed for a bucket")
    private MutableCounterLong processLifecycleCount;

    @Metric(about =
        "Total number of list requests sent during lifecycle processing")
    private MutableCounterLong sentListRequestCount;

    @Metric(about = "Total time spent in milliseconds for processing" +
        " lifecycle rules for a bucket")
    private MutableCounterLong totalProcessLifeCycleTimeMs;

    private Metrics(String bucket) {
      this.bucket = bucket;
      registry = new MetricsRegistry(SOURCE_NAME);
    }

    private void unRegister() {
      MetricsSystem ms = DefaultMetricsSystem.instance();
      ms.unregisterSource(getMetricsName(bucket));
      registry = null;
    }

    private static String getMetricsName(String bucket) {
      return SOURCE_NAME + "$" + bucket;
    }

    private static Metrics create(String bucket) {
      MetricsSystem ms = DefaultMetricsSystem.instance();
      return ms.register(getMetricsName(bucket), "S3 Object Gateway Metrics",
          new Metrics(bucket));
    }

    @Override
    public void getMetrics(MetricsCollector collector, boolean all) {
      MetricsRecordBuilder recordBuilder = collector.addRecord(SOURCE_NAME)
          .tag(Interns.info("bucket", "bucket name"), bucket);

      checkKeyCount.snapshot(recordBuilder, true);
      processKeyByPrefixSuccessCount.snapshot(recordBuilder, true);
      processKeyByTagSuccessCount.snapshot(recordBuilder, true);
      processLifecycleCount.snapshot(recordBuilder, true);
      sentListRequestCount.snapshot(recordBuilder, true);
      totalProcessLifeCycleTimeMs.snapshot(recordBuilder, true);
    }
  }

  public static synchronized void unRegister(String bucket) {
    if (RETENTION_METRICS.containsKey(bucket)) {
      RETENTION_METRICS.get(bucket).unRegister();
    }
  }

  public static synchronized void destroy() {
    RETENTION_METRICS.values().forEach(Metrics::unRegister);
    RETENTION_METRICS.clear();
    instance = null;
  }

  private Metrics getOrCreate(String bucket) {
    if (RETENTION_METRICS.containsKey(bucket)) {
      return RETENTION_METRICS.get(bucket);
    }
    return createBucketMetric(bucket);
  }

  public void setLifecycleMaxThreadCount(long count) {
    lifecycleMaxThreadCount.set(count);
  }

  public void setLifecycleActiveThreadCount(long count) {
    lifecycleActiveThreadCount.set(count);
  }

  public void setLifecycleConfigurationCount(long count) {
    lifecycleConfigurationCount.set(count);
  }

  public void incCheckKeyCount(String bucket) {
    getOrCreate(bucket).checkKeyCount.incr();
  }

  public void incProcessKeyByPrefixSuccessCount(String bucket) {
    getOrCreate(bucket).processKeyByPrefixSuccessCount.incr();
  }

  public void incProcessKeyByTagSuccessCount(String bucket) {
    getOrCreate(bucket).processKeyByTagSuccessCount.incr();
  }

  public void incProcessLifecycleCount(String bucket) {
    getOrCreate(bucket).processLifecycleCount.incr();
  }

  public void incSentListRequestCount(String bucket) {
    getOrCreate(bucket).sentListRequestCount.incr();
  }

  public void totalProcessTimeMs(String bucket, long count) {
    getOrCreate(bucket).totalProcessLifeCycleTimeMs.incr(count);
  }

  public void removeDeletedBucketMetrics(Set<String> buckets) {
    RETENTION_METRICS.keySet().removeIf(bucket -> {
      if (!buckets.contains(bucket)) {
        unRegister(bucket);
        return true;
      }
      return false;
    });
  }

}

"""Batch job: compute hourly threat event counts from HDFS logs."""
import logging
import time
import sys
from pyspark.sql import functions as F
from common import logging_setup
from common import hbase_client
from batch import config as batch_config


def compute_timeline(df):
    """Aggregate event counts by date+hour and threat_label.

    Args:
        df: Spark DataFrame with columns: timestamp, threat_label.

    Returns:
        DataFrame with columns: period_key, benign_count, suspicious_count, malicious_count.
    """
    result = (
        df.withColumn("ts", F.to_timestamp(F.col("timestamp")))
        .withColumn("date_str", F.date_format(F.col("ts"), "yyyy-MM-dd"))
        .withColumn("hour_str", F.lpad(F.hour(F.col("ts")).cast("string"), 2, "0"))
        .withColumn("period_key", F.concat(F.col("date_str"), F.lit("#"), F.col("hour_str")))
        .groupBy("period_key")
        .agg(
            F.sum(F.when(F.col("threat_label") == "benign", 1).otherwise(0))
            .alias("benign_count"),
            F.sum(F.when(F.col("threat_label") == "suspicious", 1).otherwise(0))
            .alias("suspicious_count"),
            F.sum(F.when(F.col("threat_label") == "malicious", 1).otherwise(0))
            .alias("malicious_count"),
        )
        .select("period_key", "benign_count", "suspicious_count", "malicious_count")
    )
    return result


def write_to_hbase(df):
    """Write threat timeline rows to HBase table 'threat_timeline'.

    Args:
        df: DataFrame with columns: period_key, benign_count, suspicious_count, malicious_count.

    Returns:
        int: number of rows written.
    """
    hbase_client.ensure_table("threat_timeline")
    rows = []

    for row in df.collect():
        row_key = row.period_key
        data = {
            b"cf:benign_count": str(int(row.benign_count)).encode(),
            b"cf:suspicious_count": str(int(row.suspicious_count)).encode(),
            b"cf:malicious_count": str(int(row.malicious_count)).encode(),
        }
        rows.append((row_key, data))

    return hbase_client.batch_write("threat_timeline", rows)


def run():
    """Entry point for the threat timeline batch job."""
    start_time = time.time()
    logging_setup.configure()
    logger = logging.getLogger(__name__)

    try:
        spark = batch_config.get_spark("threat_timeline")

        df = spark.read.csv(batch_config.hdfs_input_path(), header=True, inferSchema=True)

        timeline_df = compute_timeline(df)
        total = write_to_hbase(timeline_df)
        logger.info("Timeline periods written to HBase: %d", total)

        output_path = batch_config.hdfs_batch_output_path("threat_timeline")
        timeline_df.write.mode("overwrite").parquet(output_path)
        logger.info("Parquet written to HDFS: %s", output_path)

        elapsed = time.time() - start_time
        logger.info("Job completed in %.1f seconds", elapsed)

        spark.stop()

    except Exception as e:
        logger.error("Job failed: %s", str(e), exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    run()

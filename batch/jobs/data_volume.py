"""Batch job: aggregate total bytes transferred per threat label from HDFS logs."""
import logging
import time
import sys
from pyspark.sql import functions as F
from common import logging_setup
from batch import config as batch_config


def compute_volume(df):
    """Sum bytes_transferred grouped by threat_label.

    Args:
        df: Spark DataFrame with columns: threat_label, bytes_transferred.

    Returns:
        DataFrame with columns: threat_label, total_bytes.
    """
    result = (
        df.withColumn("bytes_transferred", F.col("bytes_transferred").cast("long"))
        .groupBy("threat_label")
        .agg(F.sum("bytes_transferred").alias("total_bytes"))
    )
    return result


def run():
    """Entry point for the data volume batch job."""
    start_time = time.time()
    logging_setup.configure()
    logger = logging.getLogger(__name__)

    try:
        spark = batch_config.get_spark("data_volume")

        df = spark.read.csv(batch_config.hdfs_input_path(), header=True, inferSchema=True)

        volume_df = compute_volume(df)
        record_count = volume_df.count()

        output_path = batch_config.hdfs_batch_output_path("data_volume")
        volume_df.write.mode("overwrite").parquet(output_path)
        logger.info("Volume records written to HDFS batch output: %d", record_count)

        elapsed = time.time() - start_time
        logger.info("Job completed in %.1f seconds", elapsed)

        spark.stop()

    except Exception as e:
        logger.error("Job failed: %s", str(e), exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    run()

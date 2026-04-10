"""Batch job: extract SQLi and XSS attack patterns from HDFS request_path logs."""
import hashlib
import logging
import time
import sys
from pyspark.sql import functions as F
from common import logging_setup
from common import hbase_client
from common import config as common_config
from batch import config as batch_config


def extract_patterns(df, sqli_pattern, xss_pattern):
    """Extract distinct SQLi and XSS patterns from request_path column.

    Args:
        df: Spark DataFrame with column: request_path (string).
        sqli_pattern: regex string for SQL injection.
        xss_pattern: regex string for XSS.

    Returns:
        DataFrame with columns: pattern, occurrences, example_path.
    """
    sqli_df = (
        df.filter(F.regexp_like(F.col("request_path"), F.lit(sqli_pattern)))
        .withColumn("pattern", F.regexp_extract(F.col("request_path"), sqli_pattern, 0))
        .select("pattern", "request_path")
    )

    xss_df = (
        df.filter(F.regexp_like(F.col("request_path"), F.lit(xss_pattern)))
        .withColumn("pattern", F.regexp_extract(F.col("request_path"), xss_pattern, 0))
        .select("pattern", "request_path")
    )

    union_df = sqli_df.union(xss_df)

    result = (
        union_df
        .filter(F.col("pattern") != "")
        .groupBy("pattern")
        .agg(
            F.count("*").alias("occurrences"),
            F.first("request_path").alias("example_path")
        )
    )
    return result


def pattern_row_key(pattern: str) -> str:
    """Compute the 16-char hex HBase row key for a pattern string.

    Args:
        pattern: the matched pattern string.

    Returns:
        16-character lowercase hex string (MD5 prefix).
    """
    return hashlib.md5(pattern.encode()).hexdigest()[:16]


def write_to_hbase(df):
    """Write attack patterns DataFrame to HBase table 'attack_patterns'.

    Args:
        df: DataFrame with columns: pattern, occurrences, example_path.

    Returns:
        int: number of rows written.
    """
    hbase_client.ensure_table("attack_patterns")
    rows = []

    for row in df.collect():
        row_key = pattern_row_key(row.pattern)
        data = {
            b"cf:pattern": row.pattern.encode(),
            b"cf:occurrences": str(int(row.occurrences)).encode(),
            b"cf:example_path": (row.example_path or "").encode(),
        }
        rows.append((row_key, data))

    return hbase_client.batch_write("attack_patterns", rows)


def run():
    """Entry point for the attack patterns batch job."""
    start_time = time.time()
    logging_setup.configure()
    logger = logging.getLogger(__name__)

    try:
        spark = batch_config.get_spark("attack_patterns")

        df = spark.read.csv(batch_config.hdfs_input_path(), header=True, inferSchema=True)

        patterns_df = extract_patterns(
            df, common_config.SQLI_PATTERN, common_config.XSS_PATTERN
        )
        total = write_to_hbase(patterns_df)
        logger.info("Distinct patterns written to HBase: %d", total)

        output_path = batch_config.hdfs_batch_output_path("attack_patterns")
        patterns_df.write.mode("overwrite").parquet(output_path)
        logger.info("Parquet written to HDFS: %s", output_path)

        elapsed = time.time() - start_time
        logger.info("Job completed in %.1f seconds", elapsed)

        spark.stop()

    except Exception as e:
        logger.error("Job failed: %s", str(e), exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    run()

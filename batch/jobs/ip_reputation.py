"""Batch job: compute IP reputation scores and attack detection from HDFS logs."""
import logging
import time
import sys
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common import logging_setup
from common import hbase_client
from common import config as common_config
from batch import config as batch_config


def compute_threat_scores(df):
    """Compute threat_score, event_count, last_seen per source_ip.

    Args:
        df: Spark DataFrame with columns: source_ip, threat_label, timestamp.

    Returns:
        DataFrame with columns: source_ip, threat_score, event_count, last_seen.
    """
    return (
        df.filter(F.col("threat_label").isin(["malicious", "suspicious"]))
        .groupBy("source_ip")
        .agg(
            F.sum(
                F.when(F.col("threat_label") == "malicious", 2)
                .when(F.col("threat_label") == "suspicious", 1)
                .otherwise(0)
            ).alias("threat_score"),
            F.count("*").alias("event_count"),
            F.max("timestamp").cast("string").alias("last_seen"),
        )
    )


def detect_brute_force(df, threshold, window_secs):
    """Flag source IPs with threshold+ blocked connections within window_secs seconds.

    Args:
        df: Spark DataFrame with columns: source_ip, action, timestamp.
        threshold: int, minimum blocked connections to flag as brute-force.
        window_secs: int, rolling window size in seconds.

    Returns:
        DataFrame with columns: source_ip, is_brute_force, max_blocked_per_min.
    """
    w = (
        Window.partitionBy("source_ip")
        .orderBy("unix_ts")
        .rangeBetween(-window_secs, 0)
    )
    return (
        df.filter(F.col("action") == "blocked")
        .withColumn("unix_ts", F.unix_timestamp(F.col("timestamp")))
        .withColumn("blocked_in_window", F.count("*").over(w))
        .filter(F.col("blocked_in_window") >= threshold)
        .groupBy("source_ip")
        .agg(F.max("blocked_in_window").alias("max_blocked_per_min"))
        .withColumn("is_brute_force", F.lit(True))
        .select("source_ip", "is_brute_force", "max_blocked_per_min")
    )


def detect_exfiltration(df, threshold_bytes, window_secs):
    """Flag source IPs transferring threshold_bytes+ within window_secs seconds.

    Args:
        df: Spark DataFrame with columns: source_ip, bytes_transferred, timestamp.
        threshold_bytes: int, byte threshold (e.g. 10485760 for 10 MB).
        window_secs: int, rolling window size in seconds.

    Returns:
        DataFrame with columns: source_ip, is_exfiltration, max_bytes_per_window.
    """
    w = (
        Window.partitionBy("source_ip")
        .orderBy("unix_ts")
        .rangeBetween(-window_secs, 0)
    )
    return (
        df.withColumn("unix_ts", F.unix_timestamp(F.col("timestamp")))
        .withColumn("bytes_long", F.col("bytes_transferred").cast("long"))
        .withColumn("bytes_in_window", F.sum("bytes_long").over(w))
        .filter(F.col("bytes_in_window") > threshold_bytes)
        .groupBy("source_ip")
        .agg(F.max("bytes_in_window").alias("max_bytes_per_window"))
        .withColumn("is_exfiltration", F.lit(True))
        .select("source_ip", "is_exfiltration", "max_bytes_per_window")
    )


def detect_tool_signatures(df, pattern):
    """Flag source IPs whose user_agent matches known attack tool patterns (sqlmap, nikto).

    Args:
        df: Spark DataFrame with columns: source_ip, user_agent.
        pattern: regex string matching tool signatures.

    Returns:
        DataFrame with columns: source_ip, has_tool_signature.
    """
    return (
        df.filter(F.regexp_like(F.col("user_agent"), F.lit(pattern)))
        .groupBy("source_ip")
        .agg(F.count("*").alias("tool_event_count"))
        .withColumn("has_tool_signature", F.lit(True))
        .select("source_ip", "has_tool_signature")
    )


def write_to_hbase(df):
    """Write ip_reputation DataFrame rows to HBase table 'ip_reputation'.

    Args:
        df: DataFrame with columns: source_ip, threat_score, event_count, last_seen,
            is_brute_force, max_blocked_per_min, is_exfiltration, max_bytes_per_window,
            has_tool_signature.

    Returns:
        int: number of rows written.
    """
    hbase_client.ensure_table("ip_reputation")
    rows = []

    for row in df.collect():
        row_key = row.source_ip
        data = {
            b"cf:threat_score":       str(int(row.threat_score)).encode(),
            b"cf:event_count":        str(int(row.event_count)).encode(),
            b"cf:last_seen":          str(row.last_seen).encode(),
            b"cf:is_brute_force":     str(bool(row.is_brute_force)).lower().encode(),
            b"cf:max_blocked_per_min": str(int(row.max_blocked_per_min)).encode(),
            b"cf:is_exfiltration":    str(bool(row.is_exfiltration)).lower().encode(),
            b"cf:max_bytes_per_window": str(int(row.max_bytes_per_window)).encode(),
            b"cf:has_tool_signature": str(bool(row.has_tool_signature)).lower().encode(),
        }
        rows.append((row_key, data))

    return hbase_client.batch_write("ip_reputation", rows)


def run():
    """Entry point for the IP reputation batch job."""
    start_time = time.time()
    logging_setup.configure()
    logger = logging.getLogger(__name__)

    try:
        spark = batch_config.get_spark("ip_reputation")

        input_path = batch_config.hdfs_input_path()
        df = spark.read.csv(input_path, header=True, inferSchema=True)
        record_count = df.count()
        logger.info("Records read from HDFS: %d", record_count)

        scores_df = compute_threat_scores(df)
        brute_df  = detect_brute_force(
            df, common_config.BRUTE_FORCE_THRESHOLD, common_config.BRUTE_FORCE_WINDOW_SECS
        )
        exfil_df  = detect_exfiltration(
            df, common_config.EXFIL_THRESHOLD_BYTES, common_config.EXFIL_WINDOW_SECS
        )
        tool_df   = detect_tool_signatures(df, common_config.TOOL_SIGNATURE_PATTERN)

        full_df = (
            scores_df
            .join(brute_df, on="source_ip", how="left")
            .join(exfil_df, on="source_ip", how="left")
            .join(tool_df,  on="source_ip", how="left")
        )
        full_df = full_df.fillna({
            "is_brute_force": False, "max_blocked_per_min": 0,
            "is_exfiltration": False, "max_bytes_per_window": 0,
            "has_tool_signature": False,
        })
        full_df.cache()

        total = write_to_hbase(full_df)
        logger.info("IP reputation records written to HBase: %d", total)
        logger.info("Brute-force IPs: %d", full_df.filter(F.col("is_brute_force")).count())
        logger.info("Exfiltration IPs: %d", full_df.filter(F.col("is_exfiltration")).count())
        logger.info("Tool-signature IPs: %d", full_df.filter(F.col("has_tool_signature")).count())

        output_path = batch_config.hdfs_batch_output_path("ip_reputation")
        full_df.write.mode("overwrite").parquet(output_path)
        full_df.unpersist()
        logger.info("Parquet written to HDFS: %s", output_path)

        elapsed = time.time() - start_time
        logger.info("Job completed in %.1f seconds", elapsed)

        spark.stop()

    except Exception as e:
        logger.error("Job failed: %s", str(e), exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    run()

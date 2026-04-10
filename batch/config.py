"""Batch-layer configuration: SparkSession factory and HDFS path helpers."""
import logging
from pyspark.sql import SparkSession
from common import config as common_config

logger = logging.getLogger(__name__)


def get_spark(app_name: str) -> SparkSession:
    """Build and return a SparkSession for the given application name.

    Reads SPARK_LOCAL env var: if true, uses master=local[*] (test mode);
    otherwise uses SPARK_MASTER_URL (cluster mode).

    Args:
        app_name: Human-readable Spark application name (shown in Spark UI).

    Returns:
        Active SparkSession instance.
    """
    master = (
        "local[*]"
        if common_config.SPARK_LOCAL
        else common_config.SPARK_MASTER_URL
    )
    logger.info("Creating SparkSession: app=%s master=%s", app_name, master)
    return (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.hadoop.fs.defaultFS", common_config.HDFS_DEFAULT_FS)
        .getOrCreate()
    )


def hdfs_input_path() -> str:
    """Return the full HDFS path to the raw CSV partition.

    Returns:
        HDFS URI string, e.g. hdfs://hadoop-master:9000/data/.../day=01/
    """
    base = common_config.HDFS_DEFAULT_FS.rstrip("/")
    data = common_config.HDFS_DATA_PATH.rstrip("/")
    partition = common_config.HDFS_PARTITION.strip("/")
    path = f"{base}{data}/{partition}/"
    logger.debug("HDFS input path: %s", path)
    return path


def hdfs_batch_output_path(job_name: str) -> str:
    """Return the HDFS output path for a batch job's intermediate Parquet output.

    Args:
        job_name: Short job name, e.g. "ip_reputation". Used as sub-directory.

    Returns:
        HDFS URI string, e.g. hdfs://hadoop-master:9000/data/cybersecurity/batch/ip_reputation/
    """
    base = common_config.HDFS_DEFAULT_FS.rstrip("/")
    batch = common_config.HDFS_BATCH_PATH.rstrip("/")
    path = f"{base}{batch}/{job_name}/"
    logger.debug("HDFS batch output path: %s", path)
    return path

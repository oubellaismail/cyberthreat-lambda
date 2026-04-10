"""Shared Spark fixtures for batch unit tests."""
import os
import pytest

os.environ.setdefault("SPARK_LOCAL", "true")
os.environ.setdefault("HBASE_HOST", "localhost")
os.environ.setdefault("HDFS_DEFAULT_FS", "file:///")
os.environ.setdefault("HDFS_DATA_PATH", "/tmp/test_input")
os.environ.setdefault("HDFS_PARTITION", "")
os.environ.setdefault("HDFS_BATCH_PATH", "/tmp/test_output")

from pyspark.sql import SparkSession

SAMPLE_CSV = os.path.join(os.path.dirname(__file__), "sample_data.csv")


@pytest.fixture(scope="session")
def spark():
    """Shared SparkSession for all batch tests."""
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("test_batch")
        .getOrCreate()
    )


@pytest.fixture(scope="session")
def real_df(spark):
    """DataFrame loaded from the 2000-row real-data sample CSV."""
    return spark.read.csv(SAMPLE_CSV, header=True, inferSchema=True)

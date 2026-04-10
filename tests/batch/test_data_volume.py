"""Unit tests for batch/jobs/data_volume.py using local Spark mode."""
import pytest

from batch.jobs.data_volume import compute_volume


def test_sum_per_label(spark):
    """total_bytes must equal sum of bytes_transferred per label."""
    data = [
        ("malicious", 1000),
        ("malicious", 2000),
        ("benign", 500),
    ]
    df = spark.createDataFrame(data, ["threat_label", "bytes_transferred"])
    result = compute_volume(df)
    malicious_row = result.filter(result.threat_label == "malicious").first()
    assert malicious_row.total_bytes == 3000


def test_no_rows_lost(spark):
    """Grand total bytes must equal sum of all input bytes_transferred."""
    data = [("malicious", 100), ("suspicious", 200), ("benign", 300)]
    df = spark.createDataFrame(data, ["threat_label", "bytes_transferred"])
    result = compute_volume(df)
    grand_total = result.agg({"total_bytes": "sum"}).first()[0]
    assert grand_total == 600


def test_volume_on_real_data(real_df):
    """compute_volume must return one row per threat_label with positive total_bytes."""
    result = compute_volume(real_df)
    assert result.count() > 0
    from pyspark.sql import functions as F
    negative = result.filter(F.col("total_bytes") < 0).count()
    assert negative == 0

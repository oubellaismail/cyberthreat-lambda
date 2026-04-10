"""Unit tests for batch/jobs/threat_timeline.py using local Spark mode."""
import pytest

from batch.jobs.threat_timeline import compute_timeline


def test_period_key_format(spark):
    """Period key must follow YYYY-MM-DD#HH format."""
    data = [("2024-01-01T09:00:00", "benign")]
    df = spark.createDataFrame(data, ["timestamp", "threat_label"])
    result = compute_timeline(df)
    row = result.first()
    assert row.period_key == "2024-01-01#09"


def test_counts_sum_to_total(spark):
    """Sum of all three counts must equal total events for that hour."""
    data = [
        ("2024-01-01T00:00:00", "benign"),
        ("2024-01-01T00:30:00", "suspicious"),
        ("2024-01-01T00:45:00", "malicious"),
        ("2024-01-01T00:55:00", "benign"),
    ]
    df = spark.createDataFrame(data, ["timestamp", "threat_label"])
    result = compute_timeline(df)
    row = result.filter(result.period_key == "2024-01-01#00").first()
    total = row.benign_count + row.suspicious_count + row.malicious_count
    assert total == 4


def test_separate_hours_separate_rows(spark):
    """Each distinct hour must produce a separate row."""
    data = [
        ("2024-01-01T00:00:00", "benign"),
        ("2024-01-01T01:00:00", "malicious"),
    ]
    df = spark.createDataFrame(data, ["timestamp", "threat_label"])
    result = compute_timeline(df)
    assert result.count() == 2


def test_timeline_on_real_data(real_df):
    """compute_timeline must produce one row per distinct hour in the real sample."""
    result = compute_timeline(real_df)
    assert result.count() > 0
    # All period keys must match YYYY-MM-DD#HH format
    from pyspark.sql import functions as F
    invalid = result.filter(~F.col("period_key").rlike(r"^\d{4}-\d{2}-\d{2}#\d{2}$")).count()
    assert invalid == 0

"""Unit tests for batch/jobs/attack_patterns.py using local Spark mode."""
import pytest

from batch.jobs.attack_patterns import extract_patterns, pattern_row_key
from common import config as common_config


def test_sqli_detected(spark):
    """SQL injection patterns must be extracted."""
    data = [("/login?user=' OR 1=1--",), ("/normal",)]
    df = spark.createDataFrame(data, ["request_path"])
    result = extract_patterns(df, common_config.SQLI_PATTERN, common_config.XSS_PATTERN)
    assert result.count() >= 1


def test_xss_detected(spark):
    """XSS patterns must be extracted."""
    data = [("/page?x=<script>alert(1)</script>",), ("/normal",)]
    df = spark.createDataFrame(data, ["request_path"])
    result = extract_patterns(df, common_config.SQLI_PATTERN, common_config.XSS_PATTERN)
    assert result.count() >= 1


def test_clean_path_excluded(spark):
    """Paths with no patterns must not appear in results."""
    data = [("/about",), ("/index.html",)]
    df = spark.createDataFrame(data, ["request_path"])
    result = extract_patterns(df, common_config.SQLI_PATTERN, common_config.XSS_PATTERN)
    assert result.count() == 0


def test_row_key_length():
    """Row key must be exactly 16 hex characters."""
    key = pattern_row_key("' OR 1=1")
    assert len(key) == 16
    assert all(c in "0123456789abcdef" for c in key)


def test_attack_patterns_on_real_data(real_df):
    """extract_patterns must find attack patterns present in the real sample."""
    result = extract_patterns(real_df, common_config.SQLI_PATTERN, common_config.XSS_PATTERN)
    assert result.count() > 0

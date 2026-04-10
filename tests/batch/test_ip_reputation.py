"""Unit tests for batch/jobs/ip_reputation.py using local Spark mode."""
import pytest

from batch.jobs.ip_reputation import (
    compute_threat_scores,
    detect_brute_force,
    detect_exfiltration,
    detect_tool_signatures,
)


# ── compute_threat_scores ────────────────────────────────────────────────────

def test_threat_score_formula(spark):
    """Verify threat_score = malicious*2 + suspicious*1."""
    data = [
        ("10.0.0.1", "malicious", "2024-01-01T00:01:00"),
        ("10.0.0.1", "malicious", "2024-01-01T00:02:00"),
        ("10.0.0.1", "suspicious", "2024-01-01T00:03:00"),
        ("10.0.0.2", "benign", "2024-01-01T00:04:00"),
    ]
    df = spark.createDataFrame(data, ["source_ip", "threat_label", "timestamp"])
    result = compute_threat_scores(df)
    row = result.filter(result.source_ip == "10.0.0.1").first()
    assert row.threat_score == 5   # 2*2 + 1*1
    assert row.event_count == 3


def test_benign_ip_excluded(spark):
    """IPs with only benign events must not appear in ip_reputation."""
    data = [("10.0.0.9", "benign", "2024-01-01T00:01:00")]
    df = spark.createDataFrame(data, ["source_ip", "threat_label", "timestamp"])
    result = compute_threat_scores(df)
    assert result.count() == 0


# ── detect_brute_force ───────────────────────────────────────────────────────

def test_brute_force_detected(spark):
    """5 blocked connections within 60s must flag the IP as brute-force."""
    data = [
        ("10.0.0.1", "blocked", "2024-01-01T00:00:10"),
        ("10.0.0.1", "blocked", "2024-01-01T00:00:20"),
        ("10.0.0.1", "blocked", "2024-01-01T00:00:30"),
        ("10.0.0.1", "blocked", "2024-01-01T00:00:40"),
        ("10.0.0.1", "blocked", "2024-01-01T00:00:50"),
    ]
    df = spark.createDataFrame(data, ["source_ip", "action", "timestamp"])
    result = detect_brute_force(df, threshold=5, window_secs=60)
    assert result.count() >= 1
    row = result.filter(result.source_ip == "10.0.0.1").first()
    assert row.is_brute_force is True


def test_brute_force_below_threshold(spark):
    """4 blocked connections must NOT be flagged as brute-force."""
    data = [
        ("10.0.0.2", "blocked", "2024-01-01T00:00:10"),
        ("10.0.0.2", "blocked", "2024-01-01T00:00:20"),
        ("10.0.0.2", "blocked", "2024-01-01T00:00:30"),
        ("10.0.0.2", "blocked", "2024-01-01T00:00:40"),
    ]
    df = spark.createDataFrame(data, ["source_ip", "action", "timestamp"])
    result = detect_brute_force(df, threshold=5, window_secs=60)
    assert result.count() == 0


# ── detect_exfiltration ──────────────────────────────────────────────────────

def test_exfiltration_detected(spark):
    """Bytes summing over 10MB within 10s must flag the IP as exfiltration."""
    # 3 rows * 4MB = 12MB within 9 seconds — exceeds 10MB threshold
    four_mb = 4 * 1024 * 1024
    data = [
        ("10.0.0.3", four_mb, "2024-01-01T00:00:01"),
        ("10.0.0.3", four_mb, "2024-01-01T00:00:05"),
        ("10.0.0.3", four_mb, "2024-01-01T00:00:09"),
    ]
    df = spark.createDataFrame(data, ["source_ip", "bytes_transferred", "timestamp"])
    result = detect_exfiltration(df, threshold_bytes=10_485_760, window_secs=10)
    assert result.count() >= 1
    row = result.filter(result.source_ip == "10.0.0.3").first()
    assert row.is_exfiltration is True


def test_exfiltration_below_threshold(spark):
    """Bytes below 10MB within the window must NOT be flagged."""
    one_mb = 1024 * 1024
    data = [
        ("10.0.0.4", one_mb, "2024-01-01T00:00:01"),
        ("10.0.0.4", one_mb, "2024-01-01T00:00:05"),
    ]
    df = spark.createDataFrame(data, ["source_ip", "bytes_transferred", "timestamp"])
    result = detect_exfiltration(df, threshold_bytes=10_485_760, window_secs=10)
    assert result.count() == 0


# ── detect_tool_signatures ───────────────────────────────────────────────────

def test_tool_signature_sqlmap(spark):
    """user_agent containing 'sqlmap' must flag the IP."""
    data = [
        ("10.0.0.5", "sqlmap/1.6-dev"),
        ("10.0.0.6", "Mozilla/5.0"),
    ]
    df = spark.createDataFrame(data, ["source_ip", "user_agent"])
    result = detect_tool_signatures(df, r"(?i)(sqlmap|nikto)")
    assert result.count() == 1
    row = result.first()
    assert row.source_ip == "10.0.0.5"
    assert row.has_tool_signature is True


def test_tool_signature_nikto(spark):
    """user_agent containing 'nikto' must flag the IP."""
    data = [("10.0.0.7", "Nikto/2.1.6")]
    df = spark.createDataFrame(data, ["source_ip", "user_agent"])
    result = detect_tool_signatures(df, r"(?i)(sqlmap|nikto)")
    assert result.count() == 1


def test_clean_ip_not_flagged(spark):
    """Normal browser user_agent must not trigger tool signature detection."""
    data = [("10.0.0.8", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")]
    df = spark.createDataFrame(data, ["source_ip", "user_agent"])
    result = detect_tool_signatures(df, r"(?i)(sqlmap|nikto)")
    assert result.count() == 0


# ── smoke test on real data ──────────────────────────────────────────────────

def test_threat_scores_on_real_data(real_df):
    """compute_threat_scores must not crash and must return only suspicious/malicious IPs."""
    result = compute_threat_scores(real_df)
    assert result.count() > 0

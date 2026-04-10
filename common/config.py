"""Shared configuration loader for all CyberThreat Lambda System packages."""
import os

# ── Phase 0 — Environment Setup (from docker-compose.yml and .env) ──────────────

HDFS_DEFAULT_FS = os.environ.get("HDFS_DEFAULT_FS", "hdfs://hadoop-master:9000")
HDFS_DATA_PATH = os.environ.get("HDFS_DATA_PATH", "/data/cybersecurity/logs")
HDFS_PARTITION = os.environ.get("HDFS_PARTITION", "year=2024/month=01/day=01")
HBASE_HOST = os.environ.get("HBASE_HOST", "hbase")
HBASE_PORT = int(os.environ.get("HBASE_PORT", "16000"))
SPARK_MASTER_URL = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")

# ── Phase 1 — Batch Layer ─────────────────────────────────────────────────────

HBASE_THRIFT_PORT = int(os.environ.get("HBASE_THRIFT_PORT", "9090"))
HDFS_BATCH_PATH = os.environ.get("HDFS_BATCH_PATH", "/data/cybersecurity/batch")
BATCH_HBASE_POOL_SIZE = int(os.environ.get("BATCH_HBASE_POOL_SIZE", "3"))
BATCH_WRITE_BATCH_SIZE = int(os.environ.get("BATCH_WRITE_BATCH_SIZE", "500"))
BRUTE_FORCE_THRESHOLD   = int(os.environ.get("BRUTE_FORCE_THRESHOLD", "5"))
BRUTE_FORCE_WINDOW_SECS = int(os.environ.get("BRUTE_FORCE_WINDOW_SECS", "60"))
EXFIL_THRESHOLD_BYTES   = int(os.environ.get("EXFIL_THRESHOLD_BYTES", "10485760"))  # 10 MB
EXFIL_WINDOW_SECS       = int(os.environ.get("EXFIL_WINDOW_SECS", "10"))
TOOL_SIGNATURE_PATTERN  = os.environ.get("TOOL_SIGNATURE_PATTERN", r"(?i)(sqlmap|nikto)")
SQLI_PATTERN = os.environ.get(
    "SQLI_PATTERN", r"(?i)(['\"]?\s*OR\s+1\s*=\s*1|UNION\s+SELECT)"
)
XSS_PATTERN = os.environ.get("XSS_PATTERN", r"(?i)<script[\s>]")
SPARK_LOCAL = os.environ.get("SPARK_LOCAL", "false").lower() == "true"

# Tasks: Phase 1 — Batch Layer (Historical Analysis)

**Input**: Design documents from `/specs/002-batch-layer/`
**Branch**: `002-batch-layer`

> **Implementation note for LLM**: Every task below contains the exact file path,
> exact function signatures, exact env-var names, exact HBase table/column names,
> and exact HDFS paths. Do NOT infer values — use what is written here verbatim.
> All Python must follow PEP 8, use `logging` (not `print`), have module-level and
> function docstrings, catch exceptions explicitly (no bare `except:`), and read
> all config from `os.environ` (never hardcode).

## Format: `[ID] [P?] [Story] Description`

---

## Phase 1: Setup

**Purpose**: Create directory structure, package manifests, and Dockerfile.

- [X] T001 Create directory structure: `batch/jobs/`, `tests/batch/` (create `__init__.py` files only — NO job logic yet). Exact paths: `batch/__init__.py` (empty), `batch/jobs/__init__.py` (empty), `tests/__init__.py` (empty if not exists), `tests/batch/__init__.py` (empty). Content of each `__init__.py`: single blank line.

- [X] T002 Create `batch/requirements.txt` with exact content:
  ```
  pyspark==3.5.1
  happybase==1.2.0
  python-dotenv==1.0.1
  ```

- [X] T003 [P] Create `batch/Dockerfile` with exact content:
  ```dockerfile
  FROM bitnami/spark:3.5.1
  USER root
  WORKDIR /app
  COPY batch/requirements.txt /app/batch/requirements.txt
  RUN pip install --no-cache-dir -r /app/batch/requirements.txt
  COPY common/ /app/common/
  COPY batch/ /app/batch/
  ```

- [X] T004 [P] Add Phase 1 environment variables to `.env` (append after existing content) and to `.env.example` (append after existing content). Exact keys and default values to append:
  ```env
  # Phase 1 — Batch Layer
  HBASE_THRIFT_PORT=9090
  HDFS_BATCH_PATH=/data/cybersecurity/batch
  BATCH_HBASE_POOL_SIZE=3
  BATCH_WRITE_BATCH_SIZE=500
  PORT_SCAN_THRESHOLD=20
  PORT_SCAN_WINDOW_SECS=300
  SQLI_PATTERN=(?i)(['"]?\s*OR\s+1\s*=\s*1|UNION\s+SELECT)
  XSS_PATTERN=(?i)<script[\s>]
  SPARK_LOCAL=false
  ```
  In `.env.example` use the same keys with same default values (these are non-sensitive).

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Shared utilities that ALL four batch jobs depend on. MUST be complete before any job is written.

**⚠️ CRITICAL**: No user story job file can be written until this phase is complete.

- [X] T005 Update `common/config.py` — add Phase 1 env-var reads. The file already exists with Phase 0 values. APPEND the following constants (do not remove existing ones):
  ```python
  # Phase 1 — Batch Layer
  HBASE_THRIFT_PORT = int(os.environ.get("HBASE_THRIFT_PORT", "9090"))
  HDFS_BATCH_PATH = os.environ.get("HDFS_BATCH_PATH", "/data/cybersecurity/batch")
  BATCH_HBASE_POOL_SIZE = int(os.environ.get("BATCH_HBASE_POOL_SIZE", "3"))
  BATCH_WRITE_BATCH_SIZE = int(os.environ.get("BATCH_WRITE_BATCH_SIZE", "500"))
  PORT_SCAN_THRESHOLD = int(os.environ.get("PORT_SCAN_THRESHOLD", "20"))
  PORT_SCAN_WINDOW_SECS = int(os.environ.get("PORT_SCAN_WINDOW_SECS", "300"))
  SQLI_PATTERN = os.environ.get(
      "SQLI_PATTERN", r"(?i)(['\"]?\s*OR\s+1\s*=\s*1|UNION\s+SELECT)"
  )
  XSS_PATTERN = os.environ.get("XSS_PATTERN", r"(?i)<script[\s>]")
  SPARK_LOCAL = os.environ.get("SPARK_LOCAL", "false").lower() == "true"
  ```
  If `common/config.py` does not yet have `import os` at the top, add it. Module docstring: `"""Shared configuration loader for all CyberThreat Lambda System packages."""`

- [X] T006 Create `common/hbase_client.py` with the following exact content:
  ```python
  """HBase connection pool and batch-write helpers using happybase."""
  import logging
  import happybase
  from contextlib import contextmanager
  from common import config

  logger = logging.getLogger(__name__)

  _pool = None


  def get_pool() -> happybase.ConnectionPool:
      """Return the singleton ConnectionPool, creating it on first call.

      Returns:
          happybase.ConnectionPool connected to HBASE_HOST:HBASE_THRIFT_PORT.
      """
      global _pool
      if _pool is None:
          _pool = happybase.ConnectionPool(
              size=config.BATCH_HBASE_POOL_SIZE,
              host=config.HBASE_HOST,
              port=config.HBASE_THRIFT_PORT,
          )
          logger.info(
              "HBase connection pool created: host=%s port=%s size=%s",
              config.HBASE_HOST,
              config.HBASE_THRIFT_PORT,
              config.BATCH_HBASE_POOL_SIZE,
          )
      return _pool


  @contextmanager
  def get_connection():
      """Context manager that borrows a connection from the pool.

      Yields:
          happybase.Connection instance.
      """
      pool = get_pool()
      with pool.connection() as conn:
          yield conn


  def ensure_table(table_name: str, families: dict | None = None) -> None:
      """Create an HBase table if it does not already exist.

      Args:
          table_name: Name of the HBase table.
          families: Dict of column family name → options, e.g. {b"cf": {}}.
                    Defaults to {b"cf": {}} if None.
      """
      if families is None:
          families = {b"cf": {}}
      with get_connection() as conn:
          existing = [t.decode() if isinstance(t, bytes) else t
                      for t in conn.tables()]
          if table_name not in existing:
              conn.create_table(table_name, families)
              logger.info("Created HBase table: %s", table_name)
          else:
              logger.debug("HBase table already exists: %s", table_name)


  def batch_write(table_name: str, rows: list[tuple[str, dict]]) -> int:
      """Write rows to HBase using a Batch for efficiency.

      Args:
          table_name: Name of the HBase table to write to.
          rows: List of (row_key_str, {b"cf:col": b"value", ...}) tuples.

      Returns:
          Number of rows written.
      """
      written = 0
      with get_connection() as conn:
          table = conn.table(table_name)
          with table.batch(batch_size=config.BATCH_WRITE_BATCH_SIZE) as batch:
              for row_key, data in rows:
                  batch.put(row_key.encode() if isinstance(row_key, str) else row_key,
                            data)
                  written += 1
      logger.info("Wrote %d rows to HBase table '%s'", written, table_name)
      return written
  ```
  Note: `HBASE_HOST` must already exist in `common/config.py` from Phase 0 (value: `os.environ.get("HBASE_HOST", "hbase")`). If it is missing, add it.

- [X] T007 Create or update `common/logging_setup.py` with the following exact content (overwrite if it already exists):
  ```python
  """Shared logging configuration for all CyberThreat Lambda System packages."""
  import logging
  import os


  def configure(level: str = "INFO") -> None:
      """Configure root logger with a consistent format.

      Args:
          level: Logging level string, e.g. "INFO", "DEBUG". Reads LOG_LEVEL
                 env var first; falls back to the level argument.
      """
      effective_level = os.environ.get("LOG_LEVEL", level).upper()
      logging.basicConfig(
          level=getattr(logging, effective_level, logging.INFO),
          format="%(asctime)s %(levelname)s %(name)s: %(message)s",
          datefmt="%Y-%m-%dT%H:%M:%S",
      )
  ```

- [X] T008 Create `batch/config.py` with the following exact content:
  ```python
  """Batch-layer configuration: SparkSession factory and HDFS path helpers."""
  import os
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
  ```
  Note: `HDFS_DEFAULT_FS`, `HDFS_DATA_PATH`, `HDFS_PARTITION`, and `SPARK_MASTER_URL`
  must already exist in `common/config.py` from Phase 0. If any are missing, add them
  with these defaults: `HDFS_DEFAULT_FS="hdfs://hadoop-master:9000"`,
  `HDFS_DATA_PATH="/data/cybersecurity/logs"`,
  `HDFS_PARTITION="year=2024/month=01/day=01"`,
  `SPARK_MASTER_URL="spark://spark-master:7077"`.

- [X] T009 Create `tests/batch/sample_data.csv` with exactly 20 rows covering all required test scenarios. The CSV MUST have this exact header and include the scenarios listed:
  ```
  timestamp,source_ip,dest_ip,dest_port,protocol,bytes_transferred,threat_label,request_path,user_agent,action,log_type
  ```
  Include these exact rows (20 total):
  ```csv
  timestamp,source_ip,dest_ip,dest_port,protocol,bytes_transferred,threat_label,request_path,user_agent,action,log_type
  2024-01-01T00:01:00,10.0.0.1,192.168.1.1,80,TCP,500,malicious,/login?user=' OR 1=1--,curl/7.68,BLOCK,web
  2024-01-01T00:02:00,10.0.0.1,192.168.1.1,443,TCP,300,malicious,/search?q=UNION SELECT * FROM users,Mozilla/5.0,BLOCK,web
  2024-01-01T00:03:00,10.0.0.1,192.168.1.1,8080,TCP,200,suspicious,/admin,curl/7.68,ALLOW,web
  2024-01-01T00:04:00,10.0.0.2,192.168.1.2,80,TCP,100,benign,/index.html,Mozilla/5.0,ALLOW,web
  2024-01-01T00:05:00,10.0.0.2,192.168.1.2,443,TCP,150,benign,/about,Mozilla/5.0,ALLOW,web
  2024-01-01T00:06:00,10.0.0.3,192.168.1.3,22,TCP,50,suspicious,/,ssh-client,ALLOW,ssh
  2024-01-01T00:07:00,10.0.0.3,192.168.1.3,23,TCP,50,suspicious,/,ssh-client,ALLOW,ssh
  2024-01-01T00:08:00,10.0.0.4,192.168.1.4,80,TCP,100,malicious,/page?x=<script>alert(1)</script>,Mozilla/5.0,BLOCK,web
  2024-01-01T00:09:00,10.0.0.4,192.168.1.4,443,TCP,200,malicious,/upload,Mozilla/5.0,BLOCK,web
  2024-01-01T01:00:00,10.0.0.5,192.168.1.5,80,TCP,11000000,malicious,/download,wget,BLOCK,web
  2024-01-01T00:01:30,10.0.0.6,192.168.1.6,21,TCP,10,suspicious,/,ftp-client,ALLOW,ftp
  2024-01-01T00:01:40,10.0.0.6,192.168.1.6,22,TCP,10,suspicious,/,ftp-client,ALLOW,ftp
  2024-01-01T00:01:50,10.0.0.6,192.168.1.6,23,TCP,10,suspicious,/,ftp-client,ALLOW,ftp
  2024-01-01T00:02:00,10.0.0.6,192.168.1.6,25,TCP,10,suspicious,/,ftp-client,ALLOW,ftp
  2024-01-01T00:02:10,10.0.0.6,192.168.1.6,53,TCP,10,suspicious,/,ftp-client,ALLOW,ftp
  2024-01-01T00:02:20,10.0.0.6,192.168.1.6,110,TCP,10,suspicious,/,ftp-client,ALLOW,ftp
  2024-01-01T00:02:30,10.0.0.6,192.168.1.6,143,TCP,10,suspicious,/,ftp-client,ALLOW,ftp
  2024-01-01T00:02:40,10.0.0.6,192.168.1.6,445,TCP,10,suspicious,/,ftp-client,ALLOW,ftp
  2024-01-01T00:02:50,10.0.0.6,192.168.1.6,3306,TCP,10,suspicious,/,ftp-client,ALLOW,ftp
  2024-01-01T00:03:00,10.0.0.6,192.168.1.6,5432,TCP,10,suspicious,/,ftp-client,ALLOW,ftp
  ```
  Note: `10.0.0.6` connects to 10 distinct TCP ports within 5 minutes — used to test
  port-scan detection (threshold is 20; this IP does NOT trigger it, so tests can also
  verify the negative case). To test the positive port-scan case in unit tests,
  generate 20 rows programmatically inside the test file.

**Checkpoint**: Foundation complete — all four job files can now be implemented.

---

## Phase 3: User Story 1 — IP Reputation Analysis (Priority: P1) 🎯 MVP

**Goal**: Compute threat scores and port-scan flags for every source IP and persist
to HBase `ip_reputation` table + HDFS `batch/ip_reputation/` Parquet.

**Independent Test**: Run `batch/jobs/ip_reputation.py` with `SPARK_LOCAL=true`;
query HBase `ip_reputation` table; verify row for `10.0.0.1` has `cf:threat_score=5`
(2 malicious × 2 + 1 suspicious × 1).

- [X] T010 [US1] Implement `batch/jobs/ip_reputation.py` with the following exact structure:

  **Module docstring**: `"""Batch job: compute IP reputation scores and port-scan detection from HDFS logs."""`

  **Imports** (exact):
  ```python
  import hashlib
  import logging
  import sys
  from pyspark.sql import functions as F
  from pyspark.sql.window import Window
  from common import logging_setup
  from common import hbase_client
  from common import config as common_config
  from batch import config as batch_config
  ```

  **Function 1** — `compute_threat_scores(df)`:
  ```
  Docstring: Compute threat_score, event_count, last_seen per source_ip.
  Args: df — Spark DataFrame with columns: source_ip, threat_label, timestamp.
  Returns: DataFrame with columns: source_ip, threat_score (long), event_count (long), last_seen (string ISO-8601).
  Logic:
    1. Filter rows where threat_label IN ('malicious', 'suspicious').
    2. GroupBy source_ip, aggregate:
       - threat_score = SUM(WHEN threat_label='malicious' THEN 2 WHEN threat_label='suspicious' THEN 1 ELSE 0)
       - event_count = COUNT(*)
       - last_seen = MAX(timestamp) cast to string
    3. Return the aggregated DataFrame.
  ```

  **Function 2** — `detect_port_scanners(df, threshold, window_secs)`:
  ```
  Docstring: Detect source IPs scanning 'threshold' or more distinct TCP dest ports within 'window_secs' seconds.
  Args:
    df — Spark DataFrame with columns: source_ip, dest_port, protocol, timestamp.
    threshold — int, minimum distinct ports to flag as scanner (use common_config.PORT_SCAN_THRESHOLD).
    window_secs — int, window size in seconds (use common_config.PORT_SCAN_WINDOW_SECS).
  Returns: DataFrame with columns: source_ip, is_port_scanner (boolean True), scanned_port_count (long).
  Logic:
    1. Filter protocol == 'TCP'.
    2. Add column unix_ts = F.unix_timestamp(F.col('timestamp')).
    3. Define Window: partitionBy('source_ip'), orderBy('unix_ts'), rangeBetween(-window_secs, 0).
    4. Add column ports_in_window = F.approx_count_distinct('dest_port').over(w).
    5. Filter rows where ports_in_window >= threshold.
    6. GroupBy source_ip, aggregate: scanned_port_count = MAX(ports_in_window).
    7. Add literal column is_port_scanner = F.lit(True).
    8. Return DataFrame with columns: source_ip, is_port_scanner, scanned_port_count.
  ```

  **Function 3** — `write_to_hbase(df)`:
  ```
  Docstring: Write ip_reputation DataFrame rows to HBase table 'ip_reputation', column family 'cf'.
  Args: df — DataFrame with columns: source_ip, threat_score, event_count, last_seen, is_port_scanner, scanned_port_count.
  Returns: int — number of rows written.
  Logic:
    1. Call hbase_client.ensure_table('ip_reputation').
    2. Collect df.collect() into a list of Row objects.
    3. Build list of (row_key, data) tuples:
       row_key = row.source_ip
       data = {
         b"cf:threat_score": str(row.threat_score).encode(),
         b"cf:event_count": str(row.event_count).encode(),
         b"cf:last_seen": str(row.last_seen).encode(),
         b"cf:is_port_scanner": str(row.is_port_scanner).lower().encode(),
         b"cf:scanned_port_count": str(row.scanned_port_count).encode(),
       }
    4. Call hbase_client.batch_write('ip_reputation', rows) and return result.
  ```

  **Function 4** — `run()`:
  ```
  Docstring: Entry point for the IP reputation batch job. Reads CSV from HDFS, computes scores, writes to HBase and HDFS Parquet.
  Returns: None.
  Logic:
    1. Call logging_setup.configure().
    2. logger = logging.getLogger(__name__).
    3. spark = batch_config.get_spark("ip_reputation").
    4. input_path = batch_config.hdfs_input_path().
    5. df = spark.read.csv(input_path, header=True, inferSchema=True).
    6. logger.info("Records read from HDFS: %d", df.count()).
    7. scores_df = compute_threat_scores(df).
    8. scanners_df = detect_port_scanners(df, common_config.PORT_SCAN_THRESHOLD, common_config.PORT_SCAN_WINDOW_SECS).
    9. full_df = scores_df.join(scanners_df, on='source_ip', how='left').
    10. full_df = full_df.fillna({'is_port_scanner': False, 'scanned_port_count': 0}).
    11. total = write_to_hbase(full_df).
    12. logger.info("IP reputation records written to HBase: %d", total).
    13. scanner_count = scanners_df.count().
    14. logger.info("Port-scan IPs detected: %d", scanner_count).
    15. output_path = batch_config.hdfs_batch_output_path("ip_reputation").
    16. full_df.write.mode("overwrite").parquet(output_path).
    17. logger.info("Parquet written to HDFS: %s", output_path).
    18. elapsed = time.time() - start_time  # add: import time; start_time = time.time() at top of run().
    19. logger.info("Job completed in %.1f seconds", elapsed).
    20. spark.stop().
  ```

  **Main guard**: `if __name__ == "__main__": run()`

**Checkpoint**: US1 complete. Query HBase `ip_reputation` table to verify.

---

## Phase 4: User Story 2 — Attack Pattern Detection (Priority: P2)

**Goal**: Extract SQLi and XSS patterns from `request_path`, persist to HBase
`attack_patterns` table + HDFS `batch/attack_patterns/` Parquet.

**Independent Test**: Run `batch/jobs/attack_patterns.py` with `SPARK_LOCAL=true`;
query HBase `attack_patterns` table; verify rows exist for `' OR 1=1` and `<script>`.

- [X] T011 [US2] Implement `batch/jobs/attack_patterns.py` with the following exact structure:

  **Module docstring**: `"""Batch job: extract SQLi and XSS attack patterns from HDFS request_path logs."""`

  **Imports** (exact):
  ```python
  import hashlib
  import logging
  import time
  from pyspark.sql import functions as F
  from common import logging_setup
  from common import hbase_client
  from common import config as common_config
  from batch import config as batch_config
  ```

  **Function 1** — `extract_patterns(df, sqli_pattern, xss_pattern)`:
  ```
  Docstring: Extract distinct SQLi and XSS patterns from request_path column.
  Args:
    df — Spark DataFrame with column: request_path (string).
    sqli_pattern — regex string for SQL injection (common_config.SQLI_PATTERN).
    xss_pattern  — regex string for XSS (common_config.XSS_PATTERN).
  Returns: DataFrame with columns: pattern (string), occurrences (long), example_path (string).
  Logic:
    1. Create sqli_df: filter df where F.regexp_like(F.col('request_path'), F.lit(sqli_pattern)) is True.
       Add column pattern = F.regexp_extract(F.col('request_path'), sqli_pattern, 0) — full match.
    2. Create xss_df: filter df where F.regexp_like(F.col('request_path'), F.lit(xss_pattern)) is True.
       Add column pattern = F.regexp_extract(F.col('request_path'), xss_pattern, 0) — full match.
    3. Union sqli_df and xss_df (select only: pattern, request_path).
    4. GroupBy pattern, aggregate:
       - occurrences = COUNT(*)
       - example_path = FIRST(request_path)
    5. Filter out rows where pattern is empty string.
    6. Return result DataFrame.
  ```

  **Function 2** — `pattern_row_key(pattern: str) -> str`:
  ```
  Docstring: Compute the 16-char hex HBase row key for a pattern string.
  Args: pattern — the matched pattern string.
  Returns: 16-character lowercase hex string (MD5 prefix).
  Logic: return hashlib.md5(pattern.encode()).hexdigest()[:16]
  ```

  **Function 3** — `write_to_hbase(df)`:
  ```
  Docstring: Write attack patterns DataFrame to HBase table 'attack_patterns', column family 'cf'.
  Args: df — DataFrame with columns: pattern, occurrences, example_path.
  Returns: int — number of rows written.
  Logic:
    1. Call hbase_client.ensure_table('attack_patterns').
    2. Collect rows.
    3. Build list of (row_key, data):
       row_key = pattern_row_key(row.pattern)
       data = {
         b"cf:pattern": row.pattern.encode(),
         b"cf:occurrences": str(row.occurrences).encode(),
         b"cf:example_path": (row.example_path or "").encode(),
       }
    4. Call hbase_client.batch_write('attack_patterns', rows) and return result.
  ```

  **Function 4** — `run()`:
  ```
  Docstring: Entry point for the attack patterns batch job.
  Returns: None.
  Logic:
    1. logging_setup.configure(); logger = logging.getLogger(__name__); start_time = time.time().
    2. spark = batch_config.get_spark("attack_patterns").
    3. df = spark.read.csv(batch_config.hdfs_input_path(), header=True, inferSchema=True).
    4. logger.info("Records read from HDFS: %d", df.count()).
    5. patterns_df = extract_patterns(df, common_config.SQLI_PATTERN, common_config.XSS_PATTERN).
    6. total = write_to_hbase(patterns_df).
    7. logger.info("Distinct patterns written to HBase: %d", total).
    8. output_path = batch_config.hdfs_batch_output_path("attack_patterns").
    9. patterns_df.write.mode("overwrite").parquet(output_path).
    10. logger.info("Parquet written to HDFS: %s", output_path).
    11. logger.info("Job completed in %.1f seconds", time.time() - start_time).
    12. spark.stop().
  ```

  **Main guard**: `if __name__ == "__main__": run()`

**Checkpoint**: US2 complete. Verify HBase `attack_patterns` table has rows.

---

## Phase 5: User Story 3 — Threat Timeline View (Priority: P3)

**Goal**: Compute hourly event counts per threat label, persist to HBase
`threat_timeline` table + HDFS `batch/threat_timeline/` Parquet.

**Independent Test**: Run `batch/jobs/threat_timeline.py` with `SPARK_LOCAL=true`;
scan HBase `threat_timeline`; verify rows exist with keys like `2024-01-01#00` and
`benign_count + suspicious_count + malicious_count` equals total events for that hour.

- [X] T012 [US3] Implement `batch/jobs/threat_timeline.py` with the following exact structure:

  **Module docstring**: `"""Batch job: compute hourly threat event counts from HDFS logs."""`

  **Imports** (exact):
  ```python
  import logging
  import time
  from pyspark.sql import functions as F
  from common import logging_setup
  from common import hbase_client
  from batch import config as batch_config
  ```

  **Function 1** — `compute_timeline(df)`:
  ```
  Docstring: Aggregate event counts by date+hour and threat_label.
  Args: df — Spark DataFrame with columns: timestamp (timestamp or string), threat_label (string).
  Returns: DataFrame with columns: period_key (string), benign_count (long), suspicious_count (long), malicious_count (long).
  Logic:
    1. Cast timestamp column to TimestampType if not already: df = df.withColumn('ts', F.to_timestamp(F.col('timestamp'))).
    2. Add date_str = F.date_format(F.col('ts'), 'yyyy-MM-dd').
    3. Add hour_str = F.lpad(F.hour(F.col('ts')).cast('string'), 2, '0').
    4. Add period_key = F.concat(F.col('date_str'), F.lit('#'), F.col('hour_str')).
    5. GroupBy period_key, aggregate:
       - benign_count    = SUM(WHEN threat_label='benign' THEN 1 ELSE 0)
       - suspicious_count = SUM(WHEN threat_label='suspicious' THEN 1 ELSE 0)
       - malicious_count  = SUM(WHEN threat_label='malicious' THEN 1 ELSE 0)
    6. Return result DataFrame with columns: period_key, benign_count, suspicious_count, malicious_count.
  ```

  **Function 2** — `write_to_hbase(df)`:
  ```
  Docstring: Write threat timeline rows to HBase table 'threat_timeline', column family 'cf'.
  Args: df — DataFrame with columns: period_key, benign_count, suspicious_count, malicious_count.
  Returns: int — number of rows written.
  Logic:
    1. hbase_client.ensure_table('threat_timeline').
    2. Collect rows.
    3. Build list of (row_key, data):
       row_key = row.period_key
       data = {
         b"cf:benign_count": str(row.benign_count).encode(),
         b"cf:suspicious_count": str(row.suspicious_count).encode(),
         b"cf:malicious_count": str(row.malicious_count).encode(),
       }
    4. Return hbase_client.batch_write('threat_timeline', rows).
  ```

  **Function 3** — `run()`:
  ```
  Docstring: Entry point for the threat timeline batch job.
  Returns: None.
  Logic:
    1. logging_setup.configure(); logger = logging.getLogger(__name__); start_time = time.time().
    2. spark = batch_config.get_spark("threat_timeline").
    3. df = spark.read.csv(batch_config.hdfs_input_path(), header=True, inferSchema=True).
    4. logger.info("Records read from HDFS: %d", df.count()).
    5. timeline_df = compute_timeline(df).
    6. total = write_to_hbase(timeline_df).
    7. logger.info("Timeline periods written to HBase: %d", total).
    8. output_path = batch_config.hdfs_batch_output_path("threat_timeline").
    9. timeline_df.write.mode("overwrite").parquet(output_path).
    10. logger.info("Parquet written to HDFS: %s", output_path).
    11. logger.info("Job completed in %.1f seconds", time.time() - start_time).
    12. spark.stop().
  ```

  **Main guard**: `if __name__ == "__main__": run()`

**Checkpoint**: US3 complete. Scan HBase `threat_timeline` to verify period keys.

---

## Phase 6: User Story 4 — Data Volume by Threat Type (Priority: P4)

**Goal**: Aggregate total `bytes_transferred` per `threat_label` and write to HDFS
`batch/data_volume/` Parquet only (no HBase write for this job).

**Independent Test**: Run `batch/jobs/data_volume.py` with `SPARK_LOCAL=true`;
run `hdfs dfs -ls /data/cybersecurity/batch/data_volume/`; verify Parquet files exist
with non-zero size.

- [X] T013 [US4] Implement `batch/jobs/data_volume.py` with the following exact structure:

  **Module docstring**: `"""Batch job: aggregate total bytes transferred per threat label from HDFS logs."""`

  **Imports** (exact):
  ```python
  import logging
  import time
  from pyspark.sql import functions as F
  from common import logging_setup
  from batch import config as batch_config
  ```

  **Function 1** — `compute_volume(df)`:
  ```
  Docstring: Sum bytes_transferred grouped by threat_label.
  Args: df — Spark DataFrame with columns: threat_label (string), bytes_transferred (numeric).
  Returns: DataFrame with columns: threat_label (string), total_bytes (long).
  Logic:
    1. Cast bytes_transferred to LongType: df = df.withColumn('bytes_transferred', F.col('bytes_transferred').cast('long')).
    2. GroupBy threat_label, aggregate: total_bytes = SUM(bytes_transferred).
    3. Return result DataFrame.
  ```

  **Function 2** — `run()`:
  ```
  Docstring: Entry point for the data volume batch job. Writes Parquet to HDFS only.
  Returns: None.
  Logic:
    1. logging_setup.configure(); logger = logging.getLogger(__name__); start_time = time.time().
    2. spark = batch_config.get_spark("data_volume").
    3. df = spark.read.csv(batch_config.hdfs_input_path(), header=True, inferSchema=True).
    4. logger.info("Records read from HDFS: %d", df.count()).
    5. volume_df = compute_volume(df).
    6. output_path = batch_config.hdfs_batch_output_path("data_volume").
    7. volume_df.write.mode("overwrite").parquet(output_path).
    8. record_count = volume_df.count().
    9. logger.info("Volume records written to HDFS batch output: %d", record_count).
    10. logger.info("Job completed in %.1f seconds", time.time() - start_time).
    11. spark.stop().
  ```

  **Main guard**: `if __name__ == "__main__": run()`

**Checkpoint**: All 4 jobs implemented and independently runnable.

---

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: Docker integration, README, and local unit tests.

- [X] T014 Update `docker-compose.yml` — add bind-mounts for `batch/` and `common/` into
  `spark-master` and `spark-worker` services. In the `spark-master` service `volumes:`
  block, ADD these two lines (do not remove existing volumes):
  ```yaml
      - ./batch:/app/batch:ro
      - ./common:/app/common:ro
  ```
  Do the same for `spark-worker`. This makes job files accessible inside containers
  without rebuilding the image. The `:ro` flag makes mounts read-only.

- [X] T015 Create `batch/README.md` with the following sections and exact content:

  **Title**: `# Phase 1 — Batch Layer`

  **Section: Purpose**
  ```
  Four independent PySpark jobs that read the raw cybersecurity CSV from HDFS,
  compute analytical views, and write results to HBase and HDFS Parquet output.
  ```

  **Section: Jobs**
  Table with columns Job, Description, HBase Table, HDFS Output:
  - ip_reputation.py | Threat scores + port-scan detection | ip_reputation | batch/ip_reputation/
  - attack_patterns.py | SQLi + XSS pattern extraction | attack_patterns | batch/attack_patterns/
  - threat_timeline.py | Hourly event counts | threat_timeline | batch/threat_timeline/
  - data_volume.py | Bytes by threat label | (none) | batch/data_volume/

  **Section: Prerequisites**
  ```
  Phase 0 quality gate must pass: hdfs dfs -ls /data/cybersecurity/logs/year=2024/month=01/day=01/
  All Docker containers running: docker compose ps
  ```

  **Section: Run a Job** — exact commands for each of the 4 jobs:
  ```bash
  docker exec spark-master spark-submit --master spark://spark-master:7077 /app/batch/jobs/ip_reputation.py
  docker exec spark-master spark-submit --master spark://spark-master:7077 /app/batch/jobs/attack_patterns.py
  docker exec spark-master spark-submit --master spark://spark-master:7077 /app/batch/jobs/threat_timeline.py
  docker exec spark-master spark-submit --master spark://spark-master:7077 /app/batch/jobs/data_volume.py
  ```

  **Section: Verify Results (Phase 1 Quality Gate)** — exact verification commands
  for HBase tables and HDFS output (copy from `specs/002-batch-layer/quickstart.md`
  Step 3 gates 1 and 2).

  **Section: Configuration** — table listing all env vars from Phase 1 with defaults
  (copy from `specs/002-batch-layer/data-model.md` Section 5).

  **Section: Local Test Mode**
  ```bash
  SPARK_LOCAL=true HBASE_HOST=localhost pytest tests/batch/ -v
  ```

  **Section: Troubleshooting** — copy the troubleshooting table from
  `specs/002-batch-layer/quickstart.md`.

- [X] T016 [P] Create `tests/batch/test_ip_reputation.py` with the following test cases.
  Use `pytest` and `pyspark.sql.SparkSession` in `local[*]` mode:
  ```python
  """Unit tests for batch/jobs/ip_reputation.py using local Spark mode."""
  import pytest
  import os
  os.environ["SPARK_LOCAL"] = "true"
  os.environ["HBASE_HOST"] = "localhost"
  os.environ["HDFS_DEFAULT_FS"] = "file:///"
  os.environ["HDFS_DATA_PATH"] = "/tmp/test_input"
  os.environ["HDFS_PARTITION"] = ""
  os.environ["HDFS_BATCH_PATH"] = "/tmp/test_output"

  from pyspark.sql import SparkSession
  from batch.jobs.ip_reputation import compute_threat_scores, detect_port_scanners

  @pytest.fixture(scope="module")
  def spark():
      return SparkSession.builder.master("local[*]").appName("test").getOrCreate()

  def test_threat_score_formula(spark):
      """threat_score = malicious*2 + suspicious*1."""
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
      assert result.filter(result.source_ip == "10.0.0.2").count() == 0

  def test_benign_ip_excluded(spark):
      """IPs with only benign events must not appear in ip_reputation."""
      data = [("10.0.0.9", "benign", "2024-01-01T00:01:00")]
      df = spark.createDataFrame(data, ["source_ip", "threat_label", "timestamp"])
      result = compute_threat_scores(df)
      assert result.count() == 0
  ```

- [X] T017 [P] Create `tests/batch/test_attack_patterns.py` with the following test cases:
  ```python
  """Unit tests for batch/jobs/attack_patterns.py using local Spark mode."""
  import pytest
  import os
  os.environ["SPARK_LOCAL"] = "true"
  from pyspark.sql import SparkSession
  from batch.jobs.attack_patterns import extract_patterns, pattern_row_key
  from common import config as common_config

  @pytest.fixture(scope="module")
  def spark():
      return SparkSession.builder.master("local[*]").appName("test_ap").getOrCreate()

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
  ```

- [X] T018 [P] Create `tests/batch/test_threat_timeline.py` with the following test cases:
  ```python
  """Unit tests for batch/jobs/threat_timeline.py using local Spark mode."""
  import pytest
  import os
  os.environ["SPARK_LOCAL"] = "true"
  from pyspark.sql import SparkSession
  from batch.jobs.threat_timeline import compute_timeline

  @pytest.fixture(scope="module")
  def spark():
      return SparkSession.builder.master("local[*]").appName("test_tl").getOrCreate()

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
      assert row.benign_count + row.suspicious_count + row.malicious_count == 4

  def test_separate_hours_separate_rows(spark):
      """Each distinct hour must produce a separate row."""
      data = [
          ("2024-01-01T00:00:00", "benign"),
          ("2024-01-01T01:00:00", "malicious"),
      ]
      df = spark.createDataFrame(data, ["timestamp", "threat_label"])
      result = compute_timeline(df)
      assert result.count() == 2
  ```

- [X] T019 [P] Create `tests/batch/test_data_volume.py` with the following test cases:
  ```python
  """Unit tests for batch/jobs/data_volume.py using local Spark mode."""
  import pytest
  import os
  os.environ["SPARK_LOCAL"] = "true"
  from pyspark.sql import SparkSession
  from batch.jobs.data_volume import compute_volume

  @pytest.fixture(scope="module")
  def spark():
      return SparkSession.builder.master("local[*]").appName("test_dv").getOrCreate()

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
  ```

---

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 (Setup)**: No dependencies — start immediately
- **Phase 2 (Foundational)**: Depends on Phase 1 — BLOCKS all user stories
- **Phase 3 (US1)**: Depends on Phase 2 completion
- **Phase 4 (US2)**: Depends on Phase 2 completion (independent of US1)
- **Phase 5 (US3)**: Depends on Phase 2 completion (independent of US1, US2)
- **Phase 6 (US4)**: Depends on Phase 2 completion (independent of all other stories)
- **Phase 7 (Polish)**: Depends on all user story phases complete

### User Story Dependencies

- **US1, US2, US3, US4**: All independent of each other — each reads from the same
  HDFS source and writes to separate HBase tables / HDFS paths. No cross-story data
  dependencies.

### Parallel Opportunities

- T003, T004 can run in parallel (different files)
- T005–T009 (Foundational) must run sequentially in listed order (T006 imports T005; T008 imports T005 and T006)
- T010–T013 (job implementations) can run in parallel after Phase 2 completes
- T016–T019 (test files) can all run in parallel

---

## Parallel Execution: After Phase 2 Complete

```
T010 ip_reputation.py  ──┐
T011 attack_patterns.py ─┤
T012 threat_timeline.py ─┼─→ T014 docker-compose.yml update
T013 data_volume.py ─────┘       ↓
                              T015 README
                              T016 test_ip_reputation.py
                              T017 test_attack_patterns.py
                              T018 test_threat_timeline.py
                              T019 test_data_volume.py
```

---

## Implementation Strategy

### MVP (User Story 1 Only)

1. Complete Phase 1 (Setup) — T001–T004
2. Complete Phase 2 (Foundational) — T005–T009 in order
3. Complete Phase 3 (US1) — T010
4. **STOP and VALIDATE**: Run `spark-submit ip_reputation.py`; query HBase `ip_reputation`
5. Proceed to US2–US4 only after US1 validates

### Full Delivery Order

Phase 1 → Phase 2 → US1 → US2 → US3 → US4 → Polish

---

## Notes

- [P] tasks = different files, no dependency on each other
- All job files follow identical structure: configure logging → get spark → read CSV → compute → write HBase → write Parquet → log counts → stop spark
- HBase table name: exact strings `'ip_reputation'`, `'attack_patterns'`, `'threat_timeline'` (no namespace prefix)
- Column family: always `b"cf"` (bytes literal)
- All HBase values stored as UTF-8 strings (`.encode()`)
- HDFS write mode: always `"overwrite"` (idempotent)
- Parquet output paths use `batch_config.hdfs_batch_output_path(job_name)` — never hardcode
- SparkSession master comes from `batch_config.get_spark()` — never hardcode

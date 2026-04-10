# Research: Phase 1 — Batch Layer (Historical Analysis)

**Branch**: `002-batch-layer` | **Date**: 2026-04-09

## 1. HDFS Input Format: CSV vs Parquet

**Decision**: Read HDFS input as CSV (SparkSession.read.csv with header=True,
inferSchema=True from `/data/cybersecurity/logs/year=2024/month=01/day=01/`).

**Rationale**: The Phase 0 ingestion pipeline uploads the raw Kaggle CSV file directly
without conversion. Reading it as CSV avoids a separate conversion step and keeps Phase 0
self-contained. PySpark's CSV reader with `inferSchema=True` handles all column types
correctly for this dataset (strings, integers, timestamps) with negligible overhead on a
single-file batch job.

**Alternatives considered**:
- Convert to Parquet during Phase 0 ingestion: Rejected — Phase 0 scope is raw ingestion
  only; adding conversion increases Phase 0 complexity and violates Phase-First principle.
- Read with explicit schema: Acceptable but `inferSchema=True` is sufficient for a
  development dataset and avoids a brittle schema definition.

---

## 2. Intermediate HDFS Output Format: Parquet

**Decision**: Write all intermediate batch results to HDFS as Parquet
(`.write.mode("overwrite").parquet(path)`) under `/data/cybersecurity/batch/<job_name>/`.

**Rationale**: Parquet provides columnar storage with predicate pushdown, which Phase 3
Spark reads benefit from significantly when filtering by `source_ip` or `date`. Parquet
also encodes schema metadata, eliminating type ambiguity in downstream reads. The
overwrite mode ensures idempotency (FR-011).

**Alternatives considered**:
- CSV output: Simpler but lacks schema metadata and is slower to read in Phase 3.
- JSON: Human-readable but larger on disk and slower to deserialise than Parquet.
- Delta Lake: Adds ACID transactions but introduces a dependency not in the approved
  tech stack; rejected per constitution Principle III/XI.

---

## 3. HBase Client: happybase + Thrift Server

**Decision**: Use `happybase 1.2.0` connecting to HBase Thrift server at `hbase:9090`.

**Rationale**: `happybase` is the approved Python HBase client (constitution Principle III).
The `dajobe/hbase:2.1.0` image starts the Thrift server automatically on port 9090 at
container startup, with no additional configuration required. Connection pooling via
`happybase.ConnectionPool(size=3)` prevents connection exhaustion when jobs write large
row batches.

**Alternatives considered**:
- `hbase-rest`: REST API alternative but slower and less idiomatic for batch inserts.
- Direct HBase Java client via Py4J: Violates Python-First principle.
- Custom socket client: Rejected — unnecessary complexity.

**HBase Thrift health check**: `dajobe/hbase:2.1.0` exposes HBase Master Web UI on port
16010. The Phase 0 healthcheck already validates this. Before batch jobs write, they
verify the Thrift connection with a `happybase.Connection.ping()` call wrapped in
explicit exception handling (no bare `except:`).

---

## 4. Threat Score Formula

**Decision**: `threat_score = (malicious_event_count × 2) + (suspicious_event_count × 1)`

**Rationale**: Confirmed in `/speckit.clarify` session (2026-04-09). The weighted formula
distinguishes confirmed malicious activity from suspicious activity without requiring
percentage normalization. It produces intuitive integer values proportional to risk
level and feeds Phase 3's blocking recommendation directly (a higher score = stronger
recommendation to block).

**Implementation**: Computed via PySpark `groupBy("source_ip").agg(...)` with conditional
sums:
```python
threat_score = F.sum(
    F.when(F.col("threat_label") == "malicious", 2)
     .when(F.col("threat_label") == "suspicious", 1)
     .otherwise(0)
)
```

---

## 5. Port-Scan Detection: PySpark Window Functions

**Decision**: Use PySpark `Window` with `rangeBetween` over Unix timestamp to detect
20+ distinct TCP destination ports from the same `source_ip` within a 5-minute window.

**Rationale**: The `Window` API with a time-based range is the idiomatic PySpark approach
for sliding-window aggregations on event data. It handles partition-boundary events
correctly (window is based on `timestamp` column, not HDFS partition date — per spec
edge case clarification).

**Implementation approach**:
```python
w = Window.partitionBy("source_ip") \
          .orderBy("unix_ts") \
          .rangeBetween(-300, 0)  # 5 minutes in seconds

result = df.filter(F.col("protocol") == "TCP") \
           .withColumn("unix_ts", F.unix_timestamp("timestamp")) \
           .withColumn("ports_in_window",
                       F.approx_count_distinct("dest_port").over(w)) \
           .filter(F.col("ports_in_window") >= 20)
```

**Alternatives considered**:
- `countDistinct` over window: Exact but memory-intensive on large windows; 
  `approx_count_distinct` (HyperLogLog) is sufficient for threshold detection at 20+.
- Self-join approach: Correct but O(n²) complexity; rejected for performance.
- Pandas UDF: Not needed; native PySpark window is simpler and avoids serialization cost.

**Port-scan result storage**: Results are merged into the `ip_reputation` HBase table as
extra fields (`is_port_scanner=true`, `scanned_port_count`) — confirmed in clarification Q2.

---

## 6. Attack Pattern Extraction: Regex on request_path

**Decision**: Use `F.regexp_extract` / `F.regexp_like` for SQLi and XSS pattern detection
on the `request_path` column.

**Rationale**: PySpark's native regex functions avoid serialization overhead of Python
UDFs. Patterns are defined as constants in `config.py` (not hardcoded inline) per
constitution Principle V.

**Patterns**:

| Type | Pattern | Notes |
|------|---------|-------|
| SQLi | `(?i)(['"]?\s*OR\s+1\s*=\s*1\|UNION\s+SELECT)` | Case-insensitive; covers `' OR 1=1` and `UNION SELECT` |
| XSS  | `(?i)<script[\s>]` | Covers `<script>` and `<script src=` variants |

**Pattern identifier (row key)**: `hashlib.md5(pattern_string.encode()).hexdigest()[:16]`
— 16-char hex prefix of MD5. Collision risk negligible for the small number of distinct
patterns in this dataset.

**Alternatives considered**:
- Python UDFs: More flexible but 3–5× slower due to serialization; not needed for simple
  regex matching.
- MLlib regex: No native MLlib function for arbitrary regex; native PySpark is simpler.

---

## 7. HBase Write Strategy: Row-Level Puts (Idempotent)

**Decision**: Write HBase rows using `happybase.Table.put(row_key, data_dict)` in batches
of 500 rows via `happybase.Batch`. On re-runs, `put` overwrites existing cells with the
same row key (HBase's default upsert behavior), satisfying FR-011 idempotency.

**Rationale**: HBase `put` is naturally idempotent for the same row key. No delete-before-
write is required. Batch size of 500 balances memory usage and Thrift round-trips on the
single-node cluster.

**Alternatives considered**:
- Delete table + recreate on each run: Atomic but loses data if job fails mid-write;
  rejected in favour of row-level upsert.
- `mutateRows` (atomic multi-row): Not needed for independence between rows.

---

## 8. Column Family Design for HBase Tables

**Decision**: Single column family `cf` for all three tables.

**Rationale**: A single column family maximises read performance for full-row queries
(Phase 3 reads all columns for a given IP in one request). Multiple column families would
only benefit workloads with mixed access patterns (e.g., some columns hot, others cold) —
not applicable here since Phase 3 always reads the full record.

**Table schemas**:

```
ip_reputation
  Row key : source_ip (string)
  cf:threat_score     (integer as bytes)
  cf:event_count      (integer as bytes)
  cf:last_seen        (ISO-8601 string)
  cf:is_port_scanner  ("true" / "false")
  cf:scanned_port_count (integer as bytes, "0" if not a scanner)

attack_patterns
  Row key : 16-char MD5 hex of pattern string
  cf:pattern          (string)
  cf:occurrences      (integer as bytes)
  cf:example_path     (string — first matching request_path)

threat_timeline
  Row key : "YYYY-MM-DD#HH" (zero-padded, lexicographic order = chronological order)
  cf:benign_count     (integer as bytes)
  cf:suspicious_count (integer as bytes)
  cf:malicious_count  (integer as bytes)
```

**Alternatives considered**:
- Separate column families `scores`, `meta`: No benefit for single-family reads;
  increases MemStore overhead.
- Store integers as strings: Simpler serialization; chosen over binary encoding for
  debuggability (values readable in `hbase shell` without decoding).

---

## 9. Local Test Mode (master=local[*])

**Decision**: All four jobs accept an optional `--local` flag (or `SPARK_LOCAL=true`
env var) that switches `SparkSession.master` to `local[*]` and reads from a local
`tests/batch/sample_data.csv` (100 rows) instead of HDFS.

**Rationale**: Constitution Principle VII requires PySpark jobs to be testable with
`master=local[*]` before cluster submission. The `--local` / env-var approach avoids
code duplication (same job file, different config) and allows `pytest` to call jobs
without Docker.

**Sample data**: 100-row CSV extract covering all `threat_label` values, at least one
SQLi pattern, one XSS pattern, and one port-scan scenario (same IP, 20+ distinct
`dest_port` values within a 5-minute window). Committed to `tests/batch/sample_data.csv`.

**Alternatives considered**:
- Separate "test" job files: Code duplication; rejected.
- Mock HDFS (hdfs-mini): Adds a test dependency with no benefit over local[*] + CSV.

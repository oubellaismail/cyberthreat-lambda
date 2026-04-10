# Data Model: Phase 1 — Batch Layer (Historical Analysis)

**Branch**: `002-batch-layer` | **Date**: 2026-04-09

Phase 1 reads from the raw HDFS partition created in Phase 0, computes four analytical
views, and persists them to three HBase tables and HDFS intermediate Parquet output.
This document defines the complete storage schema that Phase 3 (Serving API) will consume.

---

## 1. HDFS Read Source

| Attribute       | Value                                                         |
|-----------------|---------------------------------------------------------------|
| Path            | `hdfs://hadoop-master:9000/data/cybersecurity/logs/year=2024/month=01/day=01/` |
| File            | `cybersecurity_threat_detection_logs.csv`                     |
| Format          | CSV with header row                                           |
| Schema inferred | Yes (`inferSchema=True`)                                      |

**Key columns used by batch jobs**:

| Column              | Type      | Used by                               |
|---------------------|-----------|---------------------------------------|
| `source_ip`         | String    | ip_reputation, port-scan              |
| `threat_label`      | String    | ip_reputation, threat_timeline, volume|
| `timestamp`         | Timestamp | ip_reputation (last_seen), timeline, port-scan window |
| `request_path`      | String    | attack_patterns (SQLi, XSS)           |
| `dest_port`         | Integer   | port-scan detection                   |
| `protocol`          | String    | port-scan detection (TCP filter)      |
| `bytes_transferred` | Long      | data_volume aggregation               |

---

## 2. HBase Tables (Batch Views)

All tables use a single column family `cf`. Values are stored as UTF-8 strings.
Tables are created by the batch jobs on first run if they do not exist.

### 2.1 `ip_reputation`

Stores aggregated threat history per source IP. Written by `ip_reputation.py` (scores,
counts, last_seen) and `ip_reputation.py` port-scan sub-job (scanner fields).

| Field                | HBase column      | Type   | Description |
|----------------------|-------------------|--------|-------------|
| *(row key)*          | —                 | String | `source_ip` value (e.g., `192.168.1.100`) |
| Threat score         | `cf:threat_score` | String | `malicious_count × 2 + suspicious_count × 1` |
| Event count          | `cf:event_count`  | String | Total malicious + suspicious events for this IP |
| Last seen            | `cf:last_seen`    | String | ISO-8601 timestamp of most recent malicious/suspicious event |
| Port scanner flag    | `cf:is_port_scanner` | String | `"true"` if IP hit port-scan threshold; `"false"` otherwise |
| Scanned port count   | `cf:scanned_port_count` | String | Max distinct TCP dest ports observed in any 5-min window; `"0"` if not a scanner |

**Row key format**: raw `source_ip` string (e.g., `10.0.0.1`).

**Write mode**: `put` (upsert) — idempotent on re-runs.

---

### 2.2 `attack_patterns`

Stores distinct SQLi and XSS signatures extracted from `request_path`. Written by
`attack_patterns.py`.

| Field          | HBase column      | Type   | Description |
|----------------|-------------------|--------|-------------|
| *(row key)*    | —                 | String | 16-char hex prefix of MD5(`pattern`) |
| Pattern string | `cf:pattern`      | String | The matched pattern (e.g., `' OR 1=1`) |
| Occurrences    | `cf:occurrences`  | String | Total count across all matching log entries |
| Example path   | `cf:example_path` | String | First `request_path` where this pattern appeared |

**Supported pattern types** (stored in `cf:pattern`):

| Pattern Type | Example pattern value |
|---|---|
| SQL injection | `' OR 1=1` |
| SQL injection | `UNION SELECT` |
| XSS           | `<script>` |

**Row key format**: `hashlib.md5(pattern.encode()).hexdigest()[:16]`

**Write mode**: `put` (upsert) — idempotent on re-runs.

---

### 2.3 `threat_timeline`

Stores hourly event counts grouped by threat label. Written by `threat_timeline.py`.

| Field              | HBase column          | Type   | Description |
|--------------------|-----------------------|--------|-------------|
| *(row key)*        | —                     | String | `YYYY-MM-DD#HH` (e.g., `2024-01-01#14`) |
| Benign count       | `cf:benign_count`     | String | Count of `threat_label=benign` events in this hour |
| Suspicious count   | `cf:suspicious_count` | String | Count of `threat_label=suspicious` events in this hour |
| Malicious count    | `cf:malicious_count`  | String | Count of `threat_label=malicious` events in this hour |

**Row key format**: `date_str + "#" + hour_str` (zero-padded hour, e.g., `2024-01-01#09`).
Lexicographic ordering equals chronological ordering.

**Write mode**: `put` (upsert) — idempotent on re-runs.

---

## 3. HDFS Intermediate Output (Parquet)

Intermediate results are written to HDFS for downstream consumption by Phase 3 (or
future ML jobs). Format: Parquet, write mode: `overwrite` (idempotent).

```
hdfs://hadoop-master:9000/data/cybersecurity/batch/
├── ip_reputation/          ← Parquet; schema: source_ip, threat_score, event_count, last_seen, is_port_scanner, scanned_port_count
├── attack_patterns/        ← Parquet; schema: pattern_id, pattern, occurrences, example_path
├── threat_timeline/        ← Parquet; schema: period_key, benign_count, suspicious_count, malicious_count
└── data_volume/            ← Parquet; schema: threat_label, total_bytes
```

**Parquet column schemas**:

#### `ip_reputation/`
| Column              | Parquet type | Notes |
|---------------------|-------------|-------|
| `source_ip`         | STRING      | Partition by first octet optional for large datasets |
| `threat_score`      | LONG        | Integer ≥ 0 |
| `event_count`       | LONG        | Integer ≥ 1 |
| `last_seen`         | STRING      | ISO-8601 |
| `is_port_scanner`   | BOOLEAN     | |
| `scanned_port_count`| LONG        | 0 if not a scanner |

#### `attack_patterns/`
| Column        | Parquet type | Notes |
|---------------|-------------|-------|
| `pattern_id`  | STRING      | 16-char MD5 hex |
| `pattern`     | STRING      | |
| `occurrences` | LONG        | |
| `example_path`| STRING      | |

#### `threat_timeline/`
| Column             | Parquet type | Notes |
|--------------------|-------------|-------|
| `period_key`       | STRING      | `YYYY-MM-DD#HH` |
| `benign_count`     | LONG        | |
| `suspicious_count` | LONG        | |
| `malicious_count`  | LONG        | |

#### `data_volume/`
| Column         | Parquet type | Notes |
|----------------|-------------|-------|
| `threat_label` | STRING      | |
| `total_bytes`  | LONG        | Sum of `bytes_transferred` |

---

## 4. Python Package Structure

```
batch/
├── __init__.py
├── Dockerfile               # FROM bitnami/spark:3.5.1; COPY batch/ + common/ into /app/
├── requirements.txt         # pyspark==3.5.1, happybase==1.2.0, python-dotenv==1.0.1
├── README.md                # Phase 1 run guide (FR-013)
├── config.py                # All env-var reads (HDFS paths, HBase host, partition, patterns)
└── jobs/
    ├── __init__.py
    ├── ip_reputation.py     # Job 1: threat scores + port-scan fields → HBase ip_reputation
    ├── attack_patterns.py   # Job 2: SQLi/XSS extraction → HBase attack_patterns
    ├── threat_timeline.py   # Job 3: hourly counts → HBase threat_timeline
    └── data_volume.py       # Job 4: bytes by label → HDFS batch/data_volume/

common/
├── __init__.py
├── config.py                # Shared env-var loader (HDFS_DEFAULT_FS, HBASE_HOST, etc.)
├── hbase_client.py          # happybase ConnectionPool wrapper
└── logging_setup.py         # Shared logging.basicConfig configuration

tests/batch/
├── sample_data.csv          # 100-row representative CSV (committed to repo)
├── test_ip_reputation.py
├── test_attack_patterns.py
├── test_threat_timeline.py
└── test_data_volume.py
```

---

## 5. Environment Variables (`.env` additions for Phase 1)

Phase 1 reads these values from `.env` (already loaded in Docker containers via
`env_file: .env` in `docker-compose.yml`). New keys to add:

| Key                       | Default Value                                              | Used By |
|---------------------------|------------------------------------------------------------|---------|
| `HBASE_THRIFT_PORT`       | `9090`                                                     | hbase_client.py |
| `HDFS_BATCH_PATH`         | `/data/cybersecurity/batch`                                | all batch jobs |
| `BATCH_HBASE_POOL_SIZE`   | `3`                                                        | hbase_client.py |
| `BATCH_WRITE_BATCH_SIZE`  | `500`                                                      | hbase_client.py |
| `PORT_SCAN_THRESHOLD`     | `20`                                                       | ip_reputation.py |
| `PORT_SCAN_WINDOW_SECS`   | `300`                                                      | ip_reputation.py |
| `SQLI_PATTERN`            | `(?i)(['"]?\s*OR\s+1\s*=\s*1\|UNION\s+SELECT)`           | attack_patterns.py |
| `XSS_PATTERN`             | `(?i)<script[\s>]`                                         | attack_patterns.py |
| `SPARK_LOCAL`             | `false`                                                    | all jobs (local test mode) |

---

## 6. Job Dependency Graph

All jobs read from the same HDFS source. No job depends on another job's output.

```
HDFS /data/cybersecurity/logs/year=2024/month=01/day=01/
    ├── → ip_reputation.py   → HBase ip_reputation + HDFS batch/ip_reputation/
    ├── → attack_patterns.py → HBase attack_patterns + HDFS batch/attack_patterns/
    ├── → threat_timeline.py → HBase threat_timeline + HDFS batch/threat_timeline/
    └── → data_volume.py     → HDFS batch/data_volume/
```

Each arrow is an independent, idempotent data flow. A single job failure does not
affect the others' outputs (confirmed in spec clarification Q3).

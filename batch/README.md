# Phase 1 — Batch Layer

## Purpose

Four independent PySpark jobs that read the raw cybersecurity CSV from HDFS,
compute analytical views, and write results to HBase and HDFS Parquet output.

## Jobs

| Job                 | Description                      | HBase Table       | HDFS Output               |
|---------------------|----------------------------------|-------------------|---------------------------|
| ip_reputation.py    | Threat scores + port-scan detect | ip_reputation     | batch/ip_reputation/      |
| attack_patterns.py  | SQLi + XSS pattern extraction    | attack_patterns   | batch/attack_patterns/    |
| threat_timeline.py  | Hourly event counts              | threat_timeline   | batch/threat_timeline/    |
| data_volume.py      | Bytes by threat label            | (none)            | batch/data_volume/        |

## Prerequisites

Phase 0 quality gate must pass:
```bash
hdfs dfs -ls /data/cybersecurity/logs/year=2024/month=01/day=01/
```

All Docker containers running:
```bash
docker compose ps
```

## Run a Job

Each job is independently runnable via `docker exec spark-master spark-submit`:

```bash
# Job 1: IP Reputation + Port-Scan Detection
docker exec spark-master spark-submit --master spark://spark-master:7077 /app/batch/jobs/ip_reputation.py

# Job 2: Attack Pattern Extraction (SQLi, XSS)
docker exec spark-master spark-submit --master spark://spark-master:7077 /app/batch/jobs/attack_patterns.py

# Job 3: Threat Timeline (Hourly Counts)
docker exec spark-master spark-submit --master spark://spark-master:7077 /app/batch/jobs/threat_timeline.py

# Job 4: Data Volume by Threat Label
docker exec spark-master spark-submit --master spark://spark-master:7077 /app/batch/jobs/data_volume.py
```

Each job takes approximately 1–5 minutes depending on dataset size and cluster load.

## Verify Results (Phase 1 Quality Gate)

### ✅ Gate 1: HBase Tables Queryable

```bash
docker exec -it hbase hbase shell
```

Inside the HBase shell:

```
hbase> list
hbase> scan 'ip_reputation', {LIMIT => 3}
hbase> scan 'attack_patterns', {LIMIT => 5}
hbase> scan 'threat_timeline', {LIMIT => 5}
hbase> exit
```

Expected:
- `ip_reputation`: rows with `cf:threat_score`, `cf:event_count`, `cf:last_seen`, `cf:is_port_scanner`, `cf:scanned_port_count`
- `attack_patterns`: rows with `cf:pattern`, `cf:occurrences`, `cf:example_path`
- `threat_timeline`: rows with keys like `2024-01-01#00`, columns `cf:benign_count`, `cf:suspicious_count`, `cf:malicious_count`

### ✅ Gate 2: HDFS Batch Output Present

```bash
docker exec hadoop-master hdfs dfs -ls /data/cybersecurity/batch/

# Verify files in each job output path
docker exec hadoop-master hdfs dfs -ls /data/cybersecurity/batch/ip_reputation/
docker exec hadoop-master hdfs dfs -ls /data/cybersecurity/batch/attack_patterns/
docker exec hadoop-master hdfs dfs -ls /data/cybersecurity/batch/threat_timeline/
docker exec hadoop-master hdfs dfs -ls /data/cybersecurity/batch/data_volume/
```

Expected: Each path contains one or more `*.parquet` or `part-*.snappy.parquet` files with non-zero size.

## Configuration

All configurable values are read from `.env` or `os.environ`:

| Key                       | Default Value | Used By |
|---------------------------|---------------|---------|
| `HBASE_THRIFT_PORT`       | 9090          | hbase_client.py |
| `HDFS_BATCH_PATH`         | /data/cybersecurity/batch | all jobs |
| `BATCH_HBASE_POOL_SIZE`   | 3             | hbase_client.py |
| `BATCH_WRITE_BATCH_SIZE`  | 500           | hbase_client.py |
| `PORT_SCAN_THRESHOLD`     | 20            | ip_reputation.py |
| `PORT_SCAN_WINDOW_SECS`   | 300           | ip_reputation.py |
| `SQLI_PATTERN`            | `(?i)(['"]?\s*OR\s+1\s*=\s*1\|UNION\s+SELECT)` | attack_patterns.py |
| `XSS_PATTERN`             | `(?i)<script[\s>]` | attack_patterns.py |
| `SPARK_LOCAL`             | false         | all jobs (local test mode) |

All jobs also read from `common/config.py` and respect `HDFS_DEFAULT_FS`, `HDFS_DATA_PATH`, `HDFS_PARTITION`, `SPARK_MASTER_URL`, and `HBASE_HOST`.

## Local Test Mode

Run a job locally (against `tests/batch/sample_data.csv`) without Docker:

```bash
SPARK_LOCAL=true HBASE_HOST=localhost pytest tests/batch/ -v
```

Or run a single job in local mode:

```bash
SPARK_LOCAL=true HBASE_HOST=localhost python batch/jobs/ip_reputation.py
```

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `ConnectionError: HBase Thrift refused` | HBase Thrift not ready | Wait 30s; run `docker logs hbase \| grep Thrift` |
| `FileNotFoundException: HDFS path not found` | Phase 0 ingestion not completed | Re-run Phase 0 HDFS ingestion steps |
| `WARN TaskScheduler: Lost executor` | Spark worker restarted | Run `docker compose restart spark-worker` then re-submit |
| `TypeError: unsupported operand type` | CSV row parsing error | Check CSV format; filter with `dropna()` |
| `HDFS safe mode` | NameNode in safe mode | `docker exec hadoop-master hdfs dfsadmin -safemode leave` |
| Job runs but HBase table empty | happybase `Batch.send()` not called | Check exception in logs; re-run job |

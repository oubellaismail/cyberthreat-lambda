# Quickstart: Phase 1 — Batch Layer (Historical Analysis)

**Branch**: `002-batch-layer` | **Date**: 2026-04-09

This guide walks through submitting all four Phase 1 batch jobs and verifying the
Phase 1 quality gate.

**Estimated time**: ~10 minutes per job (after images are already pulled from Phase 0)

---

## Prerequisites

| Requirement | Check |
|---|---|
| Phase 0 quality gate passed | `docker exec hadoop-master hdfs dfs -ls /data/cybersecurity/logs/year=2024/month=01/day=01/` returns the CSV file |
| All containers running | `docker compose ps` shows all containers healthy |
| Dataset loaded in HDFS | Non-zero file size confirmed in the `ls` output above |

---

## Step 1 — Build the Batch Package (first time only)

The `batch/` jobs run inside the existing `spark-master` container — no separate build
step is required. The `batch/` directory is bind-mounted (or copied) into `/app/batch/`
inside the container.

Verify the jobs are accessible:

```bash
docker exec spark-master ls /app/batch/jobs/
```

Expected: `ip_reputation.py  attack_patterns.py  threat_timeline.py  data_volume.py`

---

## Step 2 — Run the Batch Jobs

Run each job independently. They can be submitted in any order.

### Job 1: IP Reputation (+ Port-Scan Detection)

```bash
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /app/batch/jobs/ip_reputation.py
```

Expected log output (last lines):
```
INFO ip_reputation: Records read from HDFS: <N>
INFO ip_reputation: IP reputation records written to HBase: <M>
INFO ip_reputation: Port-scan IPs detected: <K>
INFO ip_reputation: Job completed in <T> seconds
```

### Job 2: Attack Patterns (SQLi + XSS)

```bash
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /app/batch/jobs/attack_patterns.py
```

Expected log output (last lines):
```
INFO attack_patterns: Records read from HDFS: <N>
INFO attack_patterns: Distinct patterns written to HBase: <P>
INFO attack_patterns: Job completed in <T> seconds
```

### Job 3: Threat Timeline

```bash
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /app/batch/jobs/threat_timeline.py
```

Expected log output (last lines):
```
INFO threat_timeline: Records read from HDFS: <N>
INFO threat_timeline: Timeline periods written to HBase: <H>
INFO threat_timeline: Job completed in <T> seconds
```

### Job 4: Data Volume by Threat Type

```bash
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /app/batch/jobs/data_volume.py
```

Expected log output (last lines):
```
INFO data_volume: Records read from HDFS: <N>
INFO data_volume: Volume records written to HDFS batch output: 3
INFO data_volume: Job completed in <T> seconds
```

---

## Step 3 — Verify Phase 1 Quality Gate

### ✅ Gate 1: HBase Tables Queryable

```bash
docker exec -it hbase hbase shell
```

Inside the HBase shell:

```
hbase> list
# Expected: TABLE names include ip_reputation, attack_patterns, threat_timeline

hbase> scan 'ip_reputation', {LIMIT => 3}
# Expected: 3 rows with cf:threat_score, cf:event_count, cf:last_seen,
#           cf:is_port_scanner, cf:scanned_port_count columns

hbase> scan 'attack_patterns', {LIMIT => 5}
# Expected: rows with cf:pattern, cf:occurrences, cf:example_path columns

hbase> scan 'threat_timeline', {LIMIT => 5}
# Expected: rows with period keys like "2024-01-01#00",
#           cf:benign_count, cf:suspicious_count, cf:malicious_count columns

hbase> exit
```

### ✅ Gate 2: HDFS Batch Output Present

```bash
docker exec hadoop-master hdfs dfs -ls /data/cybersecurity/batch/
```

Expected output — all four directories present:
```
Found 4 items
drwxr-xr-x   - root supergroup   0  /data/cybersecurity/batch/ip_reputation
drwxr-xr-x   - root supergroup   0  /data/cybersecurity/batch/attack_patterns
drwxr-xr-x   - root supergroup   0  /data/cybersecurity/batch/threat_timeline
drwxr-xr-x   - root supergroup   0  /data/cybersecurity/batch/data_volume
```

Verify Parquet files exist in each directory:

```bash
docker exec hadoop-master hdfs dfs -ls /data/cybersecurity/batch/ip_reputation/
# Expected: one or more *.parquet or part-*.snappy.parquet files with non-zero size
```

### ✅ Gate 3: Phase 1 README Present

```bash
ls batch/README.md
```

Expected: file exists with non-zero size.

---

## Step 4 — Spot-Check a Known IP

Query a specific IP that you know from the CSV has malicious entries:

```bash
docker exec -it hbase hbase shell <<< "get 'ip_reputation', '<your_ip>'"
```

Expected: row with `threat_score > 0` and `event_count > 0`.

---

## Running Jobs in Local Test Mode

To test a job without the Docker cluster (useful during development):

```bash
# From the repo root (host machine)
SPARK_LOCAL=true \
HBASE_HOST=localhost \
HDFS_DEFAULT_FS=file:/// \
python batch/jobs/ip_reputation.py
```

Or run the pytest suite:

```bash
pytest tests/batch/ -v
```

Expected: all 4 test files pass against `tests/batch/sample_data.csv`.

---

## Re-Running a Failed Job

If one job fails, re-run it independently without affecting other jobs' results:

```bash
# Example: re-run only the attack_patterns job
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /app/batch/jobs/attack_patterns.py
```

All jobs are idempotent — a re-run overwrites existing HBase rows and Parquet output
with correct values.

---

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `ConnectionError: HBase Thrift refused` | HBase Thrift not yet started | Wait 30s; run `docker logs hbase \| grep Thrift` to confirm |
| `FileNotFoundException: HDFS path not found` | Phase 0 ingestion not completed | Re-run Phase 0 HDFS ingestion steps |
| `WARN TaskScheduler: Lost executor` | Spark worker restarted | Run `docker compose restart spark-worker` then re-submit |
| `TypeError: unsupported operand type` | `inferSchema` failed on malformed CSV row | Check CSV for corrupt lines; filter with `dropna()` |
| `HDFS safe mode` | NameNode in safe mode | `docker exec hadoop-master hdfs dfsadmin -safemode leave` |
| Job runs but HBase table empty | happybase `Batch.send()` not called | Check for exceptions in job logs; re-run job |

---

## What's Next

Once all three quality gates pass, Phase 1 is complete. Proceed to:

```
/speckit.specify  →  002-speed-layer (Phase 2)
```

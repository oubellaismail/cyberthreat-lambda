# Quickstart: Phase 0 — Environment Setup & Data Ingestion

**Branch**: `001-environment-setup` | **Date**: 2026-04-09

This guide walks through bringing the CyberThreat Lambda System stack online from
scratch and verifying all five Phase 0 quality gates.

**Estimated time**: ~5 minutes (after images are pulled)

---

## Prerequisites

| Requirement | Version | Check |
|---|---|---|
| Docker Engine | ≥ 24.0 | `docker --version` |
| docker compose plugin | v2 | `docker compose version` |
| Free disk space | ≥ 10 GB | For images + HDFS volumes |
| Dataset file | — | `cybersecurity_threat_detection_logs.csv` from Kaggle (aryan208) |

---

## Step 1 — Place the Dataset

Create a `data/` directory at the repository root and copy the dataset into it:

```bash
mkdir -p data
cp /path/to/cybersecurity_threat_detection_logs.csv data/
```

This directory is bind-mounted (read-only) into `hadoop-master` at `/data/input`.
It is gitignored — do not commit the CSV file.

---

## Step 2 — Start the Stack

```bash
docker compose up -d
```

Docker will:
1. Pull all pinned images (first run only — ~5–10 min depending on connection)
2. Create the `cybersec-net` bridge network
3. Create all named volumes
4. Start all 12 containers (11 core + `kafka-init`)
5. `kafka-init` will wait for Kafka to become healthy, then auto-create the
   `cybersecurity-logs` topic (3 partitions) and exit with code 0

Wait ~60–90 seconds for Hadoop NameNode and HBase to fully initialize.

---

## Step 3 — Ingest the Dataset into HDFS

Run these commands once after the stack is up. Data persists in named volumes across
restarts, so this step only needs to be repeated if you run `docker compose down -v`.

```bash
# Create the partitioned HDFS directory
docker exec hadoop-master hdfs dfs -mkdir -p \
  /data/cybersecurity/logs/year=2024/month=01/day=01

# Create the batch output directory (used by Phase 1)
docker exec hadoop-master hdfs dfs -mkdir -p \
  /data/cybersecurity/batch

# Upload the dataset from the bind-mounted /data/input directory
docker exec hadoop-master hdfs dfs -put \
  /data/input/cybersecurity_threat_detection_logs.csv \
  /data/cybersecurity/logs/year=2024/month=01/day=01/

# Verify the upload
docker exec hadoop-master hdfs dfs -ls \
  /data/cybersecurity/logs/year=2024/month=01/day=01/
```

Expected output of the final `ls` command:
```
Found 1 items
-rw-r--r--   1 root supergroup   <size>  2024-01-01  /data/cybersecurity/logs/year=2024/month=01/day=01/cybersecurity_threat_detection_logs.csv
```

---

## Step 4 — Verify All Services

Run each check below. All five must pass for the Phase 0 quality gate.

### ✅ Gate 1: HDFS NameNode Active

Open in browser: `http://localhost:9870`

Or via CLI:
```bash
docker exec hadoop-master hdfs dfsadmin -report
```

Expected: NameNode reports "Live datanodes: 2" with no errors.

> **Safe mode issue?** If HDFS is in safe mode, run:
> ```bash
> docker exec hadoop-master hdfs dfsadmin -safemode leave
> ```

---

### ✅ Gate 2: Kafka Topic Exists

```bash
docker exec kafka kafka-topics \
  --bootstrap-server kafka:9092 \
  --describe \
  --topic cybersecurity-logs
```

Expected output:
```
Topic: cybersecurity-logs  PartitionCount: 3  ReplicationFactor: 1
```

---

### ✅ Gate 3: HBase Shell Responsive

```bash
docker exec -it hbase hbase shell <<< 'list'
```

Expected: HBase shell starts, prints `TABLE` header, exits 0.

---

### ✅ Gate 4: Cassandra cqlsh Responsive

```bash
docker exec -it cassandra cqlsh -e 'DESCRIBE keyspaces;'
```

Expected: Lists built-in keyspaces (`system`, `system_auth`, `system_distributed`,
`system_schema`, `system_traces`) without error.

---

### ✅ Gate 5: Spark Master UI Accessible

Open in browser: `http://localhost:8080`

Or via CLI:
```bash
curl -s http://localhost:8080 | grep -o "Spark Master"
```

Expected: Returns `Spark Master`.

---

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `hadoop-master` exits immediately | NameNode format failed | Run `docker compose down -v && docker compose up -d` to re-format |
| Kafka topic not found after `up` | `kafka-init` exited before Kafka was ready | Run `docker compose up kafka-init` to re-run the init container |
| HBase shell hangs | HBase startup takes 60–90s | Wait and retry; check `docker logs hbase` |
| Cassandra refuses `cqlsh` | Cassandra still bootstrapping | Wait ~30s; Cassandra can take 45–60s to accept connections |
| HDFS safe mode | DataNodes not yet registered | Run `hdfs dfsadmin -safemode leave` |

---

## Resetting the Stack

**Soft reset** (stop + restart, data preserved):
```bash
docker compose down
docker compose up -d
```

**Hard reset** (destroy all data, requires re-ingestion):
```bash
docker compose down -v
docker compose up -d
# Then re-run Step 3 (HDFS ingestion)
```

---

## What's Next

Once all five gates pass, Phase 0 is complete. Proceed to:

```
/speckit.specify  →  001-batch-layer (Phase 1)
```

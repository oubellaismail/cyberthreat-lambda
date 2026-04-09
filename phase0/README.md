# Phase 0 — Environment Setup & Data Ingestion

## Purpose

Stand up the full CyberThreat Lambda System infrastructure and load the dataset
into HDFS. This phase is the prerequisite for all subsequent phases.

## Prerequisites

| Requirement | Minimum Version | Check Command |
|---|---|---|
| Docker Engine | 24.0 | `docker --version` |
| docker compose plugin | v2 | `docker compose version` |
| Free disk space | 10 GB | — |

## Configuration Options

All configurable values are in `.env` at the repository root.

| Variable | Default | Description |
|---|---|---|
| `HDFS_PARTITION` | `year=2024/month=01/day=01` | HDFS partition path for dataset |
| `HDFS_DATASET_FILENAME` | `cybersecurity_threat_detection_logs.csv` | Dataset filename |
| `KAFKA_TOPIC` | `cybersecurity-logs` | Kafka topic name |
| `KAFKA_PARTITIONS` | `3` | Number of Kafka partitions |
| `PORT_HDFS_UI` | `9870` | HDFS NameNode Web UI host port |
| `PORT_DASHBOARD` | `8081` | Dashboard host port |

## How to Run

### Step 1 — Place the Dataset

```bash
mkdir -p data
cp /path/to/cybersecurity_threat_detection_logs.csv data/
```

Download the dataset from Kaggle: search for "cybersecurity threat detection logs aryan208".
The file is bind-mounted read-only into `hadoop-master` at `/data/input/`.

### Step 2 — Start the Stack

```bash
docker compose up -d
```

First run pulls all images (~5–10 min). Subsequent starts take ~60–90s.
The `kafka-init` container auto-creates the `cybersecurity-logs` topic and exits.

### Step 3 — Ingest the Dataset into HDFS (run once)

```bash
# Create partitioned HDFS directory
docker exec hadoop-master hdfs dfs -mkdir -p \
  /data/cybersecurity/logs/year=2024/month=01/day=01

# Create batch output directory (used by Phase 1)
docker exec hadoop-master hdfs dfs -mkdir -p \
  /data/cybersecurity/batch

# Upload the dataset from the bind-mounted directory
docker exec hadoop-master hdfs dfs -put \
  /data/input/cybersecurity_threat_detection_logs.csv \
  /data/cybersecurity/logs/year=2024/month=01/day=01/

# Verify the upload
docker exec hadoop-master hdfs dfs -ls \
  /data/cybersecurity/logs/year=2024/month=01/day=01/
```

Expected output of the `ls` command:
```
Found 1 items
-rw-r--r--   1 root supergroup   <size>  /data/cybersecurity/logs/year=2024/month=01/day=01/cybersecurity_threat_detection_logs.csv
```

**Data persists across restarts.** Re-run this step only after `docker compose down -v`.

### Step 4 — Verify All Quality Gates

Run all five checks. All must pass before Phase 1 begins.

#### Gate 1: HDFS NameNode Active

```bash
docker exec hadoop-master hdfs dfsadmin -report
```
Expected: `Live datanodes: 2`

Browser: http://localhost:9870 → NameNode status = "active"

> **Safe mode?** Run: `docker exec hadoop-master hdfs dfsadmin -safemode leave`

#### Gate 2: Dataset in HDFS

```bash
docker exec hadoop-master hdfs dfs -ls /data/cybersecurity/logs/year=2024/month=01/day=01/
```
Expected: CSV file listed with non-zero size.

#### Gate 3: Kafka Topic Exists

```bash
docker exec kafka kafka-topics \
  --bootstrap-server kafka:9092 \
  --describe \
  --topic cybersecurity-logs
```
Expected: `PartitionCount: 3  ReplicationFactor: 1`

#### Gate 4: HBase Shell Responsive

```bash
docker exec -it hbase hbase shell <<< 'list'
```
Expected: Shell starts, prints `TABLE`, exits 0.

#### Gate 5: Cassandra cqlsh Responsive

```bash
docker exec -it cassandra cqlsh -e 'DESCRIBE keyspaces;'
```
Expected: Lists system keyspaces without error.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `hadoop-master` exits on startup | Run `docker compose down -v && docker compose up -d` |
| Kafka topic not found | Run `docker compose up kafka-init` to re-run topic creation |
| HBase shell hangs | Wait 90s; check `docker logs hbase` |
| Cassandra refuses cqlsh | Wait 60s; Cassandra bootstrapping takes time |
| HDFS safe mode | `docker exec hadoop-master hdfs dfsadmin -safemode leave` |

## Resetting

```bash
# Soft reset (data preserved)
docker compose down && docker compose up -d

# Hard reset (destroys all HDFS data — requires re-ingestion)
docker compose down -v && docker compose up -d
```

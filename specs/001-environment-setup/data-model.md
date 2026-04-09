# Data Model: Phase 0 — Environment Setup & Data Ingestion

**Branch**: `001-environment-setup` | **Date**: 2026-04-09

Phase 0 establishes the storage infrastructure but writes no application data.
This document defines the storage entities, volume layout, and inter-layer
contracts that downstream phases depend on.

---

## 1. Docker Services Entity

Represents a running container defined in `docker-compose.yml`.

| Field              | Value / Constraint                                      |
|--------------------|---------------------------------------------------------|
| `service_name`     | Unique string; used as hostname on `cybersec-net`       |
| `image`            | Fully pinned version tag (e.g., `cassandra:4.1.4`)     |
| `network`          | MUST be `cybersec-net` (bridge)                         |
| `restart`          | `unless-stopped` (all core services)                   |
| `healthcheck`      | Required for services depended upon by other containers |

**Core services** (Phase 0 quality gate must pass for all):
`hadoop-master`, `hadoop-worker1`, `hadoop-worker2`, `zookeeper`, `kafka`,
`kafka-init`, `hbase`, `cassandra`, `spark-master`, `spark-worker`, `api`,
`dashboard`

**Bonus services** (excluded from Phase 0 quality gate via `profiles: [bonus]`):
`grafana`, `influxdb`

---

## 2. Named Docker Volumes

Named volumes persist HDFS and Cassandra data across `docker compose down` / `up` cycles.

| Volume Name      | Attached Service   | Container Mount Path   | Purpose                          |
|------------------|--------------------|------------------------|----------------------------------|
| `namenode-data`  | `hadoop-master`    | `/hadoop/dfs/name`     | HDFS NameNode metadata + fsimage |
| `datanode1-data` | `hadoop-worker1`   | `/hadoop/dfs/data`     | HDFS DataNode block storage      |
| `datanode2-data` | `hadoop-worker2`   | `/hadoop/dfs/data`     | HDFS DataNode block storage      |
| `cassandra-data` | `cassandra`        | `/var/lib/cassandra`   | Cassandra SSTables + commitlog   |
| `hbase-data`     | `hbase`            | `/data`                | HBase store files                |

**Lifecycle rules**:
- Volumes are created on first `docker compose up` and persist until `docker compose down -v`.
- `docker compose down` (without `-v`) stops containers but preserves all volume data.
- Re-running `docker compose up -d` after a normal `down` restores full state with no
  re-ingestion required.

---

## 3. Bind-Mount: Dataset Input

| Field            | Value                                           |
|------------------|-------------------------------------------------|
| Host path        | `./data/` (relative to repository root)        |
| Container path   | `/data/input` inside `hadoop-master`            |
| Mode             | Read-only (`:ro`)                               |
| File             | `cybersecurity_threat_detection_logs.csv`       |
| Git status       | Directory gitignored; file not committed to repo |

---

## 4. HDFS Directory Structure

```
hdfs://hadoop-master:9000/
└── data/
    └── cybersecurity/
        ├── logs/                              ← raw input (Phase 0 writes here)
        │   └── year=2024/
        │       └── month=01/
        │           └── day=01/
        │               └── cybersecurity_threat_detection_logs.csv
        └── batch/                             ← intermediate results (Phase 1 writes here)
            ├── ip_reputation/
            ├── attack_patterns/
            └── threat_timeline/
```

**Partition key convention**: Hive-style `key=value` directories enable Spark partition
pruning. The `year`/`month`/`day` values are fixed at `2024/01/01` for Phase 0 (see
research.md §6). Phase 1 batch jobs read from `/data/cybersecurity/logs/` with partition
filtering.

**Ownership**: HDFS paths under `/data/cybersecurity/batch/` are created empty in Phase 0
and owned by Phase 1. Phase 0 MUST NOT write to the `batch/` subtree.

---

## 5. Kafka Topic Configuration

| Attribute           | Value                   |
|---------------------|-------------------------|
| Topic name          | `cybersecurity-logs`    |
| Partitions          | 3                       |
| Replication factor  | 1                       |
| Created by          | `kafka-init` container (auto, on startup) |
| `--if-not-exists`   | Yes — creation is idempotent              |
| Retention           | Default (7 days) — sufficient for dev/demo |

**Consumer group convention** (Phase 2 contract): Spark Streaming consumer MUST use
group ID `cybersecurity-spark-consumer`. Producer (Phase 2) writes JSON records to this
topic; no data written in Phase 0.

---

## 6. Environment Configuration (`.env`)

All configurable values are externalised in `.env` at the repository root and loaded
by `docker-compose.yml` via `env_file: .env`. No value is hardcoded in more than one
location.

| Key                           | Default Value                      | Used By              |
|-------------------------------|------------------------------------|----------------------|
| `HDFS_DEFAULT_FS`             | `hdfs://hadoop-master:9000`        | Hadoop, Spark        |
| `HDFS_DATA_PATH`              | `/data/cybersecurity/logs`         | ingestion script     |
| `HDFS_PARTITION`              | `year=2024/month=01/day=01`        | ingestion script     |
| `HDFS_DATASET_FILENAME`       | `cybersecurity_threat_detection_logs.csv` | ingestion script |
| `KAFKA_BOOTSTRAP_SERVER`      | `kafka:9092`                       | kafka-init, Phase 2  |
| `KAFKA_TOPIC`                 | `cybersecurity-logs`               | kafka-init, Phase 2  |
| `KAFKA_PARTITIONS`            | `3`                                | kafka-init           |
| `CASSANDRA_HOST`              | `cassandra`                        | Phase 2, Phase 3     |
| `CASSANDRA_TTL_ACTIVE_THREATS`| `86400`                            | Phase 2              |
| `HBASE_HOST`                  | `hbase`                            | Phase 1, Phase 3     |
| `SPARK_MASTER_URL`            | `spark://spark-master:7077`        | Phase 1, Phase 2     |

---

## 7. Service Dependency Graph

Startup ordering enforced via `depends_on` with `condition: service_healthy`:

```
zookeeper (healthy)
    └── kafka (healthy)
            └── kafka-init (runs once, exits 0)

hadoop-master (healthy)
    ├── hadoop-worker1
    └── hadoop-worker2

hbase          (independent; uses embedded ZK in Phase 0)
cassandra      (independent)
spark-master   (healthy)
    └── spark-worker

api            (depends_on: hbase, cassandra, spark-master)
dashboard      (independent — serves static files only in Phase 0)
```

**Note**: `kafka-init` has `restart: "no"` — it exits after creating the topic and must
not restart in a loop. All other core services have `restart: unless-stopped`.

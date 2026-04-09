# Research: Phase 0 — Environment Setup & Data Ingestion

**Branch**: `001-environment-setup` | **Date**: 2026-04-09

## 1. Hadoop Docker Image

**Decision**: Use `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` and
`bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8`

**Rationale**: The `bde2020` Big Data Europe images are the de-facto standard for running
Hadoop on Docker. They ship with HDFS, YARN, and a clean entrypoint that handles NameNode
format on first boot and skips re-format on subsequent boots (idempotent). The
`hadoop3.2.1-java8` tag is stable, widely tested in lambda-architecture examples, and
compatible with the Spark 3.5.x version chosen for PySpark jobs.

**Alternatives considered**:
- `apache/hadoop` (official Apache image): Less mature Docker integration, fewer community
  examples for multi-node compose setups.
- Custom Dockerfile from scratch: Significant maintenance burden; no benefit for this
  project scope.
- `sequenceiq/hadoop-docker`: Outdated (Hadoop 2.x), no longer maintained.

**Key env vars required**:
```
CORE_CONF_fs_defaultFS=hdfs://hadoop-master:9000
HDFS_CONF_dfs_replication=1
HDFS_CONF_dfs_namenode_datanode_registration_ip-hostname-check=false
```

---

## 2. Kafka + Zookeeper Image

**Decision**: `confluentinc/cp-zookeeper:7.6.1` and `confluentinc/cp-kafka:7.6.1`

**Rationale**: Confluent Platform images are the most tested Kafka Docker images available.
Version 7.6.1 ships Kafka 3.6.1 with native health-check support, proper JVM heap tuning
for Docker, and stable `KAFKA_ADVERTISED_LISTENERS` handling for container-to-container
communication. The version pairing (7.6.1 ↔ 7.6.1) guarantees Zookeeper/Kafka
compatibility.

**Alternatives considered**:
- `bitnami/kafka`: Good alternative but slightly different env var conventions; Confluent
  better documented for `cybersec-net` style bridge networking.
- `apache/kafka` (KRaft mode, no Zookeeper): KRaft is production-ready in Kafka 3.6+ but
  removes Zookeeper dependency. Kept Zookeeper for maximum compatibility with HBase
  (HBase 2.x uses Zookeeper for coordination — same Zookeeper instance can be shared).

**`kafka-init` container pattern**:
```yaml
kafka-init:
  image: confluentinc/cp-kafka:7.6.1
  depends_on:
    kafka:
      condition: service_healthy
  command: >
    bash -c "kafka-topics --create
      --bootstrap-server kafka:9092
      --topic cybersecurity-logs
      --partitions 3
      --replication-factor 1
      --if-not-exists"
  restart: "no"
```
The `--if-not-exists` flag makes the init idempotent (safe on `docker compose up` retry).
`restart: "no"` prevents the init container from looping after it exits 0.

---

## 3. HBase Docker Image

**Decision**: `dajobe/hbase:2.1.0`

**Rationale**: `dajobe/hbase` is explicitly referenced in Plan.md and is the most
straightforward single-node HBase Docker image with a working HBase shell. It uses
its own embedded Zookeeper by default, but can be configured to use the shared
Confluent Zookeeper container (reduces resource usage). For Phase 0, the embedded
Zookeeper is acceptable; Phase 1 can reconfigure if needed.

**Alternatives considered**:
- `harisekhon/hbase`: Another well-known option; `dajobe/hbase` chosen to match Plan.md.
- Custom HBase Dockerfile: Unnecessary complexity for Phase 0.

**Health check**:
```yaml
healthcheck:
  test: ["CMD", "hbase", "shell", "<<< 'list'"]
  interval: 30s
  timeout: 10s
  retries: 5
  start_period: 60s
```

---

## 4. Cassandra Docker Image

**Decision**: `cassandra:4.1.4`

**Rationale**: Cassandra 4.1.x is the current stable LTS release. The official Docker Hub
image (`cassandra:4.1.4`) ships with `cqlsh` pre-installed and supports the
`cassandra-driver` Python library (constitution Principle III). The `4.1.4` tag is
pinned for reproducibility.

**Alternatives considered**:
- `cassandra:5.0`: Too new; potential driver compatibility issues with `cassandra-driver`
  Python library.
- `datastax/dse-server`: Enterprise edition, unnecessary for this project.

**TTL note**: Cassandra TTL for `active_threats` table is 86400s — enforced in Phase 2, not
Phase 0. Phase 0 only verifies `cqlsh` connectivity.

---

## 5. Spark Docker Image

**Decision**: `bitnami/spark:3.5.1`

**Rationale**: Bitnami Spark images have excellent Docker Compose support, pre-configured
master/worker modes via `SPARK_MODE` env var, and work out-of-the-box with PySpark
(Python 3.11 included). Version 3.5.1 is compatible with Hadoop 3.2.x (same Hadoop libs).
The single `bitnami/spark` image serves both `spark-master` and `spark-worker` roles via
env var, reducing image count.

**Alternatives considered**:
- `apache/spark`: Official image but less Docker-compose-friendly; requires more manual
  entrypoint configuration.
- Custom Spark Dockerfile: Needed only if adding custom Python dependencies at the Spark
  level; deferred to Phase 1 when `batch/requirements.txt` is known.

**spark-master/worker config**:
```yaml
spark-master:
  image: bitnami/spark:3.5.1
  environment:
    SPARK_MODE: master
    SPARK_RPC_AUTHENTICATION_ENABLED: "no"

spark-worker:
  image: bitnami/spark:3.5.1
  environment:
    SPARK_MODE: worker
    SPARK_MASTER_URL: spark://spark-master:7077
```

---

## 6. HDFS Partition Date Strategy

**Decision**: Use a single fixed partition `year=2024/month=01/day=01/` for Phase 0 ingestion.

**Rationale**: The Kaggle dataset `cybersecurity_threat_detection_logs.csv` (aryan208) does
not encode date information in its filename. Using a representative fixed date keeps Phase 0
simple. Phase 1 batch jobs can add richer partitioning if needed. The partition path is
externalised in `.env` so it can be changed without modifying scripts.

**Alternatives considered**:
- Parse timestamps from the CSV itself: Requires Python preprocessing before ingestion,
  violating Phase 0 simplicity.
- No partitioning (flat `/data/cybersecurity/logs/`): Loses Spark partition-pruning
  capability needed for Phase 1 performance.

---

## 7. Named Volume Strategy

**Decision**: Named volumes for stateful services; bind-mount only for dataset input.

| Service        | Volume Name          | Mount Path (container)  |
|----------------|----------------------|-------------------------|
| hadoop-master  | `namenode-data`      | `/hadoop/dfs/name`      |
| hadoop-worker1 | `datanode1-data`     | `/hadoop/dfs/data`      |
| hadoop-worker2 | `datanode2-data`     | `/hadoop/dfs/data`      |
| cassandra      | `cassandra-data`     | `/var/lib/cassandra`    |
| hbase          | `hbase-data`         | `/data`                 |
| hadoop-master  | `./data` (bind)      | `/data/input` (read-only) |

**Rationale**: Named volumes persist across `docker compose down` / `up` cycles (clarification
Q4). The dataset bind-mount (`./data:/data/input:ro`) gives `hadoop-master` access to the CSV
without a `docker cp` step (clarification Q1). The bind-mount is read-only to prevent
accidental modification of the source data.

---

## 8. Network & Port Mapping

**Decision**: Single bridge network `cybersec-net`; expose only developer-facing ports to host.

| Service        | Host Port | Container Port | Purpose              |
|----------------|-----------|----------------|----------------------|
| hadoop-master  | 9870      | 9870           | HDFS NameNode Web UI |
| hadoop-master  | 8088      | 8088           | YARN ResourceManager |
| kafka          | 9092      | 9092           | Kafka broker         |
| spark-master   | 8080      | 8080           | Spark master UI      |
| spark-master   | 7077      | 7077           | Spark submit port    |
| hbase          | 16000     | 16000          | HBase master         |
| hbase          | 16020     | 16020          | HBase RegionServer   |
| cassandra      | 9042      | 9042           | CQL native transport |
| api            | 5000      | 5000           | Flask REST API       |
| dashboard      | 8080*     | 80             | Nginx dashboard      |

*Dashboard uses host port 8081 to avoid conflict with Spark master UI on 8080.

All inter-service communication uses service hostnames on `cybersec-net` (no host ports
needed for internal traffic).

---

## 9. `.env` File Structure

All configurable values externalised per constitution Principle V:

```env
# Network
NETWORK_NAME=cybersec-net

# HDFS
HDFS_DEFAULT_FS=hdfs://hadoop-master:9000
HDFS_REPLICATION=1
HDFS_DATA_PATH=/data/cybersecurity/logs
HDFS_PARTITION=year=2024/month=01/day=01
HDFS_DATASET_FILENAME=cybersecurity_threat_detection_logs.csv

# Kafka
KAFKA_BOOTSTRAP_SERVER=kafka:9092
KAFKA_TOPIC=cybersecurity-logs
KAFKA_PARTITIONS=3
KAFKA_REPLICATION_FACTOR=1

# Cassandra
CASSANDRA_HOST=cassandra
CASSANDRA_PORT=9042
CASSANDRA_TTL_ACTIVE_THREATS=86400

# HBase
HBASE_HOST=hbase
HBASE_PORT=16000

# Spark
SPARK_MASTER_URL=spark://spark-master:7077

# Ports (host-exposed)
PORT_HDFS_UI=9870
PORT_YARN_UI=8088
PORT_SPARK_UI=8080
PORT_KAFKA=9092
PORT_CASSANDRA=9042
PORT_API=5000
PORT_DASHBOARD=8081
```

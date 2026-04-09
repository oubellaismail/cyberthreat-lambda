# Contract: Storage Layout

**Phase**: 0 — Environment Setup & Data Ingestion
**Version**: 1.0.0
**Status**: Ratified

This contract defines the HDFS directory layout, Kafka topic configuration, and
Docker network/hostname conventions that all downstream phases (1–4) depend on.
Any change to these values is a breaking change and requires updating all
dependent phases.

---

## HDFS Path Contract

### Raw Input (written by Phase 0, read by Phase 1)

```
hdfs://hadoop-master:9000/data/cybersecurity/logs/
  year=2024/month=01/day=01/
    cybersecurity_threat_detection_logs.csv
```

| Property          | Value                                               |
|-------------------|-----------------------------------------------------|
| Base path         | `/data/cybersecurity/logs/`                         |
| Partition format  | `year=YYYY/month=MM/day=DD/` (Hive-style)           |
| File format       | CSV (raw, unmodified from Kaggle dataset)           |
| Phase 0 write     | YES — single file upload via `hdfs dfs -put`        |
| Phase 1 read      | YES — Spark reads with partition pruning enabled    |
| Phase 2 read      | NO — speed layer reads from Kafka, not HDFS         |

### Batch Intermediate Results (written by Phase 1, read by Phase 3)

```
hdfs://hadoop-master:9000/data/cybersecurity/batch/
  ip_reputation/
  attack_patterns/
  threat_timeline/
```

| Property     | Value                                                |
|--------------|------------------------------------------------------|
| Base path    | `/data/cybersecurity/batch/`                         |
| Phase 0      | Directories created empty; Phase 0 does NOT write    |
| Phase 1      | Writes Parquet/CSV results from Spark batch jobs     |
| Phase 3      | Flask API reads via HBase (after Phase 1 writes)     |

---

## Kafka Topic Contract

| Attribute          | Value                 | Binding? |
|--------------------|-----------------------|----------|
| Topic name         | `cybersecurity-logs`  | YES      |
| Partitions         | 3                     | YES      |
| Replication factor | 1                     | YES      |
| Record format      | JSON (one log entry per message) | Phase 2 defines schema |
| Consumer group     | `cybersecurity-spark-consumer` | Phase 2 convention |

Phase 0 creates the topic. Phase 2 defines and publishes the JSON message schema.
Changing the topic name or partition count after Phase 2 begins is a breaking change.

---

## Docker Network Contract

All inter-service communication MUST use these hostnames on the `cybersec-net` network.
No IP address hardcoding is permitted (constitution Principle IV).

| Hostname        | Service              | Default Port(s)   | Protocol |
|-----------------|----------------------|-------------------|----------|
| `hadoop-master` | HDFS NameNode        | 9000 (FS), 9870 (UI) | HDFS / HTTP |
| `kafka`         | Kafka broker         | 9092              | Kafka    |
| `zookeeper`     | ZooKeeper            | 2181              | ZK       |
| `hbase`         | HBase master         | 16000, 16020      | Thrift   |
| `cassandra`     | Cassandra node       | 9042              | CQL      |
| `spark-master`  | Spark master         | 7077, 8080 (UI)   | Spark    |
| `api`           | Flask REST API       | 5000              | HTTP     |
| `dashboard`     | Nginx dashboard      | 80 (internal)     | HTTP     |

Host-exposed ports (developer access only — not used for inter-container communication):

| Service         | Host Port | Purpose              |
|-----------------|-----------|----------------------|
| `hadoop-master` | 9870      | HDFS NameNode Web UI |
| `hadoop-master` | 8088      | YARN ResourceManager |
| `kafka`         | 9092      | Kafka (direct test)  |
| `spark-master`  | 8080      | Spark master UI      |
| `cassandra`     | 9042      | cqlsh (direct test)  |
| `api`           | 5000      | Flask REST API       |
| `dashboard`     | 8081      | Dashboard (Nginx)    |

---

## Environment Variable Contract

Downstream phases MUST read these values from environment variables (sourced from `.env`
or container `environment:` blocks). Direct hardcoding is a constitution Principle V
violation.

| Variable                       | Value                                    |
|--------------------------------|------------------------------------------|
| `HDFS_DEFAULT_FS`              | `hdfs://hadoop-master:9000`              |
| `HDFS_DATA_PATH`               | `/data/cybersecurity/logs`               |
| `HDFS_PARTITION`               | `year=2024/month=01/day=01`              |
| `KAFKA_BOOTSTRAP_SERVER`       | `kafka:9092`                             |
| `KAFKA_TOPIC`                  | `cybersecurity-logs`                     |
| `CASSANDRA_HOST`               | `cassandra`                              |
| `CASSANDRA_PORT`               | `9042`                                   |
| `CASSANDRA_TTL_ACTIVE_THREATS` | `86400`                                  |
| `HBASE_HOST`                   | `hbase`                                  |
| `SPARK_MASTER_URL`             | `spark://spark-master:7077`              |

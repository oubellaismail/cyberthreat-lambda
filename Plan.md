# Big Data Cybersecurity Threat Detection — Project Plan
**Architecture**: Lambda | **Dataset**: cybersecurity_threat_detection_logs.csv | **Runtime**: 100% Docker (nothing runs locally)

## Docker Services Overview

All components run as Docker containers on the same network (`cybersec-net`). Zero local Python/Java installs required.

| Container | Image | Role |
|---|---|---|
| `hadoop-master` | custom hadoop | HDFS NameNode + YARN ResourceManager |
| `hadoop-worker1` | custom hadoop | HDFS DataNode + YARN NodeManager |
| `hadoop-worker2` | custom hadoop | HDFS DataNode + YARN NodeManager |
| `zookeeper` | confluentinc/cp-zookeeper | Kafka coordination |
| `kafka` | confluentinc/cp-kafka | Message broker (topic: cybersecurity-logs) |
| `hbase` | dajobe/hbase | Batch views storage |
| `cassandra` | cassandra:4 | Speed layer storage (active threats) |
| `spark-master` | bitnami/spark | PySpark batch + streaming jobs |
| `spark-worker` | bitnami/spark | Spark worker node |
| `api` | python:3.11-slim | Flask REST API (built from `api/Dockerfile`) |
| `dashboard` | nginx:alpine | Serves static HTML/JS dashboard |
| `grafana` *(bonus)* | grafana/grafana | Bonus dashboard |
| `influxdb` *(bonus)* | influxdb:2 | Bonus metrics store |

All services defined in a single `docker-compose.yml` at the project root.

---

## Dataset Schema — Canonical Reference

**File**: `cybersecurity_threat_detection_logs.csv` (Kaggle: aryan208/cybersecurity-threat-detection-logs)
**Rows**: ~6,000,000 | **Location at runtime**: HDFS `/data/cybersecurity/logs/year=2024/month=01/day=01/`

| Column | Type | Example | Notes |
|---|---|---|---|
| `timestamp` | string (ISO 8601) | `2024-05-01T00:00:00` | Parse with `to_timestamp()` in Spark |
| `source_ip` | string | `192.168.1.125` | Row key for `ip_reputation` HBase table |
| `dest_ip` | string | `192.168.1.124` | Destination address |
| `protocol` | string | `TCP`, `UDP`, `HTTP`, `HTTPS`, `ICMP`, `SSH`, `FTP` | No `dest_port` column exists — port-scan detection skipped |
| `action` | string | `blocked`, `allowed` | Firewall action |
| `threat_label` | string | `benign`, `suspicious`, `malicious` | Target label for all jobs and ML bonus |
| `log_type` | string | `firewall`, `application` | Log source type |
| `bytes_transferred` | integer | `10889` | No nulls; cast to `long` for aggregations |
| `user_agent` | string | `Nmap Scripting Engine`, `Mozilla/5.0 ...` | Useful for signature detection (Phase 2) |
| `request_path` | string | `/login?UNION SELECT`, `/<script>` | Contains SQLi/XSS patterns for attack_patterns job |

**Known Constraints** (verified against actual file):
- **No `dest_port` column** — port-scan detection (`detect_port_scanners`) is skipped at runtime with a warning; unit tests still pass using injected test data
- **No nulls** in `timestamp`, `request_path`, `bytes_transferred`
- `threat_label` has exactly 3 values: `benign` (~90%), `suspicious` (~7%), `malicious` (~3%)
- Attack patterns (`UNION SELECT`, `<script>`) appear in `request_path` starting around row 780

---

## How to Use This Plan

Each phase below maps to a **speckit feature**. For every phase, follow this workflow in order:

```
/speckit.specify   → write the feature spec
/speckit.clarify   → resolve ambiguities in the spec
/speckit.plan      → generate architecture, data model, research
/speckit.tasks     → generate actionable, ordered tasks.md
/speckit.implement → execute tasks one by one
/speckit.analyze   → validate consistency across all artifacts
```

All specs, plans, and tasks live under `specs/<phase-name>/` (created by speckit per phase).

---

## Phase 0 — Environment Setup & Data Ingestion

**Goal**: Bring up the full Dockerized Lambda stack and load the dataset into HDFS.

**Scope**:
- Write `docker-compose.yml` defining all services on `cybersec-net`
- `docker compose up -d` starts everything — no local installs
- Create partitioned HDFS directory structure: `/data/cybersecurity/logs/year=YYYY/month=MM/day=DD/`
- Copy `cybersecurity_threat_detection_logs.csv` into `hadoop-master` container and run `hdfs dfs -put`
- Create Kafka topic `cybersecurity-logs` with 3 partitions (via `kafka` container)
- Verify cluster health: HDFS web UI, Kafka broker, HBase shell, Cassandra `cqlsh`

**Speckit feature name**: `000-environment-setup`

**Deliverable**: `docker compose up` brings everything online; `hdfs dfs -ls` confirms data loaded.

---

## Phase 1 — Batch Layer (Historical Analysis)

**Goal**: Deep analysis of historical logs using Spark; store results in HBase.

**Scope**:
- Read partitioned logs from HDFS as Parquet/CSV via Spark
- Spark batch jobs:
  - **Top 10 malicious IPs** — filter `threat_label IN (suspicious, malicious)`, group by `source_ip`
  - **Port scan detection** — TCP connections to 20+ distinct dest ports from same IP within 5-minute window
  - **Attack path analysis** — regex extraction of SQLi (`' OR 1=1`, `UNION SELECT`) and XSS (`<script>`) patterns from `request_path`
  - **Data volume by threat type** — `SUM(bytes_transferred)` grouped by `threat_label`
- Write batch views to HBase tables:
  - `ip_reputation` — row key: `source_ip`, cols: `threat_score`, `event_count`, `last_seen`
  - `attack_patterns` — row key: `pattern_hash`, cols: `pattern`, `occurrences`, `example_path`
  - `threat_timeline` — row key: `date#hour`, cols: `benign_count`, `suspicious_count`, `malicious_count`
- Write intermediate results to HDFS: `/data/cybersecurity/batch/`

**Run**: `docker exec spark-master spark-submit /app/batch/<job>.py`

**Speckit feature name**: `001-batch-layer`

**Deliverable**: Python package `batch/` with a `Dockerfile`; jobs submitted via `spark-master` container; HBase tables queryable from `hbase` container shell.

---

## Phase 2 — Speed Layer (Real-Time Detection)

**Goal**: Stream logs through Kafka → Spark Streaming → Cassandra for sub-5s threat alerts.

**Scope**:
- **Kafka Producer**: Python script (`producer.py`) that replays CSV rows at configurable rate, publishing JSON to `cybersecurity-logs` topic
- **Spark Streaming consumer**:
  - Brute-force detection: 5+ failed connections from same `source_ip` within 1-minute window
  - Known attack signatures: match `user_agent` or `request_path` against patterns (`sqlmap`, `nikto`, `' OR 1=1--`)
  - Abnormal data transfer: `bytes_transferred > 10MB` within 10-second window
  - Compute real-time `threat_score` per `source_ip`
- **Cassandra storage**:
  - Keyspace: `cybersecurity_realtime`
  - Table `active_threats`: `ip_source (PK)`, `last_seen`, `threat_score`, `attack_types (list)`, `ttl=86400`

**Bonus (within this phase)**:
- **Multi-step attack correlation**: detect reconnaissance → exploitation sequences — e.g., port scan from IP followed by SQLi attempt within a time window; store correlated chains in Cassandra table `attack_chains`
- **Adaptive scoring threshold**: adjust brute-force and exfiltration thresholds dynamically based on rolling baseline of the last 24h (store baseline stats in Cassandra `scoring_config` table)

**Run**:
- Producer: `docker exec spark-master python /app/streaming/producer.py`
- Consumer: `docker exec spark-master spark-submit /app/streaming/consumer.py`

**Speckit feature name**: `002-speed-layer`

**Deliverable**: Python package `streaming/`; producer and consumer run inside `spark-master` container; live records visible in Cassandra via `docker exec cassandra cqlsh`.

---

## Phase 3 — Serving Layer (REST API)

**Goal**: Unified REST API merging batch history (HBase) and real-time state (Cassandra).

**Scope**:
- REST endpoint: `GET /threats/ip/{ip_address}`
  - Returns: historical score (HBase `ip_reputation`), active threats (Cassandra `active_threats`), blocking recommendation
- REST endpoint: `GET /threats/summary`
  - Returns: top 10 IPs, attack type breakdown, timeline (last 24h vs historical)
- REST endpoint: `GET /threats/patterns`
  - Returns: top attack patterns from batch layer
- Tech stack: Flask (Python) with `flask`, `happybase` (HBase), `cassandra-driver`
- Runs in `api` container (built from `api/Dockerfile`), exposed on host port `5000`
- Connects to `hbase` and `cassandra` containers via `cybersec-net` by container name
- Health check: `GET /health` returning Hadoop/Cassandra/HBase connectivity status

**Speckit feature name**: `003-serving-api`

**Deliverable**: `api` container live; `curl http://localhost:5000/threats/ip/<ip>` returns merged JSON.

---

## Phase 4 — Dashboard & Visualization

**Goal**: Visual interface showing real-time and historical threats.

**Scope**:
- Single-page HTML/JS app that polls the REST API every 5 seconds
- Required visualizations:
  - **Threat map**: table of top 10 malicious IPs with scores
  - **Attack timeline**: bar chart — benign vs suspicious vs malicious per hour
  - **Protocol breakdown**: pie chart by `protocol` for malicious traffic
  - **Live alerts feed**: scrolling list of active threats from Cassandra (auto-refresh)
- Static files served by `dashboard` container (`nginx:alpine`), exposed on host port `8080`
- Polls `api` container at `http://localhost:5000` every 5 seconds

**Bonus (within this phase)**:
- **Geolocation map**: use `ip-api.com` to resolve `source_ip` coordinates; render an interactive world map (Leaflet.js) with threat pins colored by severity (benign=green, suspicious=orange, malicious=red)
- **Grafana + InfluxDB**: `grafana` and `influxdb` containers already defined in `docker-compose.yml`; Spark Streaming writes metrics to `influxdb`; Grafana exposed on port `3000`

**Speckit feature name**: `004-dashboard`

**Deliverable**: `http://localhost:8080` renders live dashboard served from `dashboard` container.

---

## Bonus Phase — ML Threat Classification

**Goal**: Replace rule-based scoring with an MLlib model trained on `threat_label`.

**Scope**:
- Feature engineering: encode `protocol`, `log_type`, `action`; normalize `bytes_transferred`
- Train RandomForest classifier on historical data via PySpark MLlib
- Export model to HDFS, load in Spark Streaming for real-time inference
- Evaluate: accuracy, precision, recall on held-out test split

**Speckit feature name**: `005-ml-classification`

**Deliverable**: Model metrics report, streaming job using ML-based scoring instead of rule thresholds.

---

## Grading Alignment

| Livrable     | Phases                   | Pondération |
|--------------|--------------------------|-------------|
| Code source  | Phase 1 + 2 (Python)     | 40%         |
| Rapport      | All phases (architecture) | 20%         |
| Dashboard    | Phase 4                  | 25%         |
| Démo         | Phase 0 → 4 integrated   | 15%         |

---

## Recommended Execution Order

```
Phase 0 → Phase 1 → Phase 2 → Phase 3 → Phase 4 → Bonus Phase (ML)
                     ↑ bonus: correlation + adaptive scoring
                                               ↑ bonus: geo map + Grafana
```

Test each phase in isolation before integration. The batch layer can be developed and verified without Kafka running.
Tackle bonuses only after the core deliverable for each phase is working.

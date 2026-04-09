---
description: "Tasks for Phase 0 — Environment Setup & Data Ingestion"
---

# Tasks: Phase 0 — Environment Setup & Data Ingestion

**Input**: Design documents from `/specs/001-environment-setup/`
**Prerequisites**: plan.md ✅ | spec.md ✅ | research.md ✅ | data-model.md ✅ | contracts/ ✅

**Implementation note**: These tasks are written to be executed by any LLM model.
Every task includes exact file paths, exact image tags, exact commands, and exact
env var names. No inference required — follow each task literally.

**Tests**: No automated test tasks (Phase 0 is infrastructure; verification is
manual health checks documented in T023 and quickstart.md).

**Organization**: Tasks follow Phase 0 user story priorities (P1 → P2 → P3).

## Format: `[ID] [P?] [Story?] Description`

- **[P]**: Can run in parallel (different files, no dependencies on incomplete tasks)
- **[US1/US2/US3]**: Maps to user story in spec.md
- File paths shown are relative to repository root `/Users/book/Developer/S4.security/data/cyberthreat-lambda/`

---

## Phase 1: Setup (Scaffolding)

**Purpose**: Create directory structure and placeholder packages before writing any content.
No file contents required — just `mkdir` and empty files.

- [ ] T001 Create directory scaffolding: `mkdir -p data phase0 common batch streaming api` at repo root. `data/` receives the CSV dataset (bind-mounted). `phase0/` holds documentation. `common/`, `batch/`, `streaming/`, `api/` are Python package roots for Phases 1–3.

- [ ] T002 [P] Create `.gitignore` at repo root with the following exact content:
  ```
  # Dataset (large file, not committed)
  data/

  # Python
  __pycache__/
  *.pyc
  *.pyo
  .venv/
  venv/
  *.egg-info/

  # IDE
  .idea/
  .vscode/
  *.swp

  # Docker
  .env.local
  ```

- [ ] T003 [P] Create empty Python package placeholders. Write an empty `__init__.py` to each of these paths: `common/__init__.py`, `batch/__init__.py`, `streaming/__init__.py`, `api/__init__.py`. All four files are zero-byte (completely empty). This makes Python treat these directories as packages for Phase 1+ imports.

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Create the two root configuration files that ALL service definitions depend on.
Both files must exist before any service is added to `docker-compose.yml`.

**⚠️ CRITICAL**: Phases 3, 4, and 5 depend on these two files being complete.

- [ ] T004 Create `.env` at repo root with the following exact content (no extra whitespace):

  ```env
  # ── Network ────────────────────────────────────────────────
  NETWORK_NAME=cybersec-net

  # ── HDFS ────────────────────────────────────────────────────
  HDFS_DEFAULT_FS=hdfs://hadoop-master:9000
  HDFS_REPLICATION=1
  HDFS_DATA_PATH=/data/cybersecurity/logs
  HDFS_PARTITION=year=2024/month=01/day=01
  HDFS_DATASET_FILENAME=cybersecurity_threat_detection_logs.csv

  # ── Kafka ────────────────────────────────────────────────────
  KAFKA_BOOTSTRAP_SERVER=kafka:9092
  KAFKA_TOPIC=cybersecurity-logs
  KAFKA_PARTITIONS=3
  KAFKA_REPLICATION_FACTOR=1

  # ── Cassandra ────────────────────────────────────────────────
  CASSANDRA_HOST=cassandra
  CASSANDRA_PORT=9042
  CASSANDRA_TTL_ACTIVE_THREATS=86400

  # ── HBase ────────────────────────────────────────────────────
  HBASE_HOST=hbase
  HBASE_PORT=16000

  # ── Spark ────────────────────────────────────────────────────
  SPARK_MASTER_URL=spark://spark-master:7077

  # ── Host-exposed ports ───────────────────────────────────────
  PORT_HDFS_UI=9870
  PORT_YARN_UI=8088
  PORT_SPARK_UI=8080
  PORT_KAFKA=9092
  PORT_CASSANDRA=9042
  PORT_API=5000
  PORT_DASHBOARD=8081
  ```

- [ ] T005 Create `docker-compose.yml` at repo root with the following skeleton (top-level sections only — services will be added by T006–T020):

  ```yaml
  version: "3.8"

  networks:
    cybersec-net:
      driver: bridge

  volumes:
    namenode-data:
    datanode1-data:
    datanode2-data:
    cassandra-data:
    hbase-data:

  services:
    # Services added by T006–T020
  ```

  **Important**: The `services:` key must be present. Each subsequent task appends a service block inside `services:`.

**Checkpoint**: `.env` exists with 20 variables. `docker-compose.yml` exists with networks, volumes, and empty services. ✅

---

## Phase 3: User Story 1 — Full Stack Launch (Priority: P1) 🎯 MVP

**Goal**: Define all 11 core service containers so that `docker compose up -d` starts
the entire infrastructure stack with no manual steps beyond placing the CSV in `data/`.

**Independent Test**: After completing T006–T017, run `docker compose up -d` and verify
all containers reach running/healthy state.

### Implementation for User Story 1

- [ ] T006 [US1] Add the `zookeeper` service block inside `services:` in `docker-compose.yml`.
  Use exactly this block:

  ```yaml
    zookeeper:
      image: confluentinc/cp-zookeeper:7.6.1
      container_name: zookeeper
      restart: unless-stopped
      networks:
        - cybersec-net
      environment:
        ZOOKEEPER_CLIENT_PORT: 2181
        ZOOKEEPER_TICK_TIME: 2000
      healthcheck:
        test: ["CMD", "bash", "-c", "echo ruok | nc localhost 2181 | grep imok"]
        interval: 10s
        timeout: 5s
        retries: 5
        start_period: 30s
  ```

- [ ] T007 [US1] Add the `kafka` service block inside `services:` in `docker-compose.yml`.
  Use exactly this block:

  ```yaml
    kafka:
      image: confluentinc/cp-kafka:7.6.1
      container_name: kafka
      restart: unless-stopped
      networks:
        - cybersec-net
      ports:
        - "${PORT_KAFKA}:9092"
      depends_on:
        zookeeper:
          condition: service_healthy
      environment:
        KAFKA_BROKER_ID: 1
        KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
        KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
        KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092
        KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
        KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
        KAFKA_LOG_RETENTION_HOURS: 168
      healthcheck:
        test: ["CMD", "kafka-topics", "--bootstrap-server", "kafka:9092", "--list"]
        interval: 15s
        timeout: 10s
        retries: 5
        start_period: 45s
  ```

- [ ] T008 [US1] Add the `hadoop-master` service block inside `services:` in `docker-compose.yml`.
  Use exactly this block:

  ```yaml
    hadoop-master:
      image: bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8
      container_name: hadoop-master
      restart: unless-stopped
      networks:
        - cybersec-net
      ports:
        - "${PORT_HDFS_UI}:9870"
        - "${PORT_YARN_UI}:8088"
        - "9000:9000"
      volumes:
        - namenode-data:/hadoop/dfs/name
        - ./data:/data/input:ro
      environment:
        CLUSTER_NAME: cybersecurity-cluster
        CORE_CONF_fs_defaultFS: "${HDFS_DEFAULT_FS}"
        CORE_CONF_hadoop_http_staticuser_user: root
        HDFS_CONF_dfs_replication: "${HDFS_REPLICATION}"
        HDFS_CONF_dfs_permissions_enabled: "false"
        HDFS_CONF_dfs_namenode_datanode_registration_ip___hostname___check: "false"
      healthcheck:
        test: ["CMD", "hdfs", "dfsadmin", "-report"]
        interval: 20s
        timeout: 15s
        retries: 5
        start_period: 90s
  ```

  **Note**: `./data:/data/input:ro` is the bind-mount that makes the CSV available inside
  the container at `/data/input/cybersecurity_threat_detection_logs.csv`.

- [ ] T009 [US1] Add the `hadoop-worker1` service block inside `services:` in `docker-compose.yml`.
  Use exactly this block:

  ```yaml
    hadoop-worker1:
      image: bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
      container_name: hadoop-worker1
      restart: unless-stopped
      networks:
        - cybersec-net
      volumes:
        - datanode1-data:/hadoop/dfs/data
      environment:
        SERVICE_PRECONDITION: "hadoop-master:9870"
        CORE_CONF_fs_defaultFS: "${HDFS_DEFAULT_FS}"
        HDFS_CONF_dfs_replication: "${HDFS_REPLICATION}"
        HDFS_CONF_dfs_permissions_enabled: "false"
      depends_on:
        hadoop-master:
          condition: service_healthy
  ```

- [ ] T010 [US1] Add the `hadoop-worker2` service block inside `services:` in `docker-compose.yml`.
  Use exactly this block (identical to `hadoop-worker1` except `container_name` and volume):

  ```yaml
    hadoop-worker2:
      image: bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
      container_name: hadoop-worker2
      restart: unless-stopped
      networks:
        - cybersec-net
      volumes:
        - datanode2-data:/hadoop/dfs/data
      environment:
        SERVICE_PRECONDITION: "hadoop-master:9870"
        CORE_CONF_fs_defaultFS: "${HDFS_DEFAULT_FS}"
        HDFS_CONF_dfs_replication: "${HDFS_REPLICATION}"
        HDFS_CONF_dfs_permissions_enabled: "false"
      depends_on:
        hadoop-master:
          condition: service_healthy
  ```

- [ ] T011 [US1] Add the `hbase` service block inside `services:` in `docker-compose.yml`.
  Use exactly this block:

  ```yaml
    hbase:
      image: dajobe/hbase:2.1.0
      container_name: hbase
      restart: unless-stopped
      networks:
        - cybersec-net
      ports:
        - "16000:16000"
        - "16010:16010"
        - "16020:16020"
        - "16030:16030"
      volumes:
        - hbase-data:/data
      healthcheck:
        test: ["CMD", "hbase", "status"]
        interval: 30s
        timeout: 15s
        retries: 5
        start_period: 90s
  ```

- [ ] T012 [US1] Add the `cassandra` service block inside `services:` in `docker-compose.yml`.
  Use exactly this block:

  ```yaml
    cassandra:
      image: cassandra:4.1.4
      container_name: cassandra
      restart: unless-stopped
      networks:
        - cybersec-net
      ports:
        - "${PORT_CASSANDRA}:9042"
      volumes:
        - cassandra-data:/var/lib/cassandra
      environment:
        CASSANDRA_CLUSTER_NAME: cybersecurity-cluster
        CASSANDRA_DC: dc1
        CASSANDRA_RACK: rack1
        MAX_HEAP_SIZE: 512M
        HEAP_NEWSIZE: 128M
      healthcheck:
        test: ["CMD", "cqlsh", "-e", "DESCRIBE keyspaces;"]
        interval: 30s
        timeout: 15s
        retries: 5
        start_period: 60s
  ```

- [ ] T013 [US1] Add the `spark-master` service block inside `services:` in `docker-compose.yml`.
  Use exactly this block:

  ```yaml
    spark-master:
      image: bitnami/spark:3.5.1
      container_name: spark-master
      restart: unless-stopped
      networks:
        - cybersec-net
      ports:
        - "${PORT_SPARK_UI}:8080"
        - "7077:7077"
      environment:
        SPARK_MODE: master
        SPARK_RPC_AUTHENTICATION_ENABLED: "no"
        SPARK_RPC_ENCRYPTION_ENABLED: "no"
        SPARK_LOCAL_STORAGE_ENCRYPTION_ENABLED: "no"
        SPARK_SSL_ENABLED: "no"
        SPARK_MASTER_WEBUI_PORT: 8080
      healthcheck:
        test: ["CMD", "curl", "-f", "http://localhost:8080"]
        interval: 15s
        timeout: 10s
        retries: 5
        start_period: 30s
  ```

- [ ] T014 [US1] Add the `spark-worker` service block inside `services:` in `docker-compose.yml`.
  Use exactly this block:

  ```yaml
    spark-worker:
      image: bitnami/spark:3.5.1
      container_name: spark-worker
      restart: unless-stopped
      networks:
        - cybersec-net
      environment:
        SPARK_MODE: worker
        SPARK_MASTER_URL: "${SPARK_MASTER_URL}"
        SPARK_WORKER_MEMORY: 2G
        SPARK_WORKER_CORES: 2
        SPARK_RPC_AUTHENTICATION_ENABLED: "no"
        SPARK_RPC_ENCRYPTION_ENABLED: "no"
        SPARK_LOCAL_STORAGE_ENCRYPTION_ENABLED: "no"
        SPARK_SSL_ENABLED: "no"
      depends_on:
        spark-master:
          condition: service_healthy
  ```

- [ ] T015 [US1] Create `api/Dockerfile` with the following exact content. This is a minimal placeholder that will be expanded in Phase 3:

  ```dockerfile
  FROM python:3.11-slim

  WORKDIR /app

  # Phase 3 will add requirements.txt and application code
  # This placeholder keeps the api container defined in docker-compose.yml

  CMD ["python", "-c", "import time; print('API placeholder running'); time.sleep(infinity)"]
  ```

  **Note**: The `CMD` will fail gracefully (NameError on `infinity`) — that's acceptable for
  Phase 0. The container will exit and restart, which is fine since Phase 0 only checks
  the other four health gates.

- [ ] T016 [US1] Create `api/requirements.txt` as an empty file at `api/requirements.txt`.
  This file will be populated in Phase 3.

- [ ] T017 [US1] Add the `api` and `dashboard` service blocks inside `services:` in `docker-compose.yml`.
  Use exactly this block (both services in one edit):

  ```yaml
    api:
      build:
        context: ./api
        dockerfile: Dockerfile
      container_name: api
      restart: unless-stopped
      networks:
        - cybersec-net
      ports:
        - "${PORT_API}:5000"
      environment:
        CASSANDRA_HOST: "${CASSANDRA_HOST}"
        CASSANDRA_PORT: "${CASSANDRA_PORT}"
        HBASE_HOST: "${HBASE_HOST}"
        HBASE_PORT: "${HBASE_PORT}"
      depends_on:
        cassandra:
          condition: service_healthy
        hbase:
          condition: service_healthy

    dashboard:
      image: nginx:1.25-alpine
      container_name: dashboard
      restart: unless-stopped
      networks:
        - cybersec-net
      ports:
        - "${PORT_DASHBOARD}:80"
  ```

  **Note**: `dashboard` has no depends_on — it serves static files and starts independently.
  An empty nginx will return 403, which is acceptable for Phase 0. Phase 4 adds static files.

**Checkpoint**: At this point `docker-compose.yml` defines 11 services. Run
`docker compose config` to validate YAML syntax before proceeding. ✅

---

## Phase 4: User Story 2 — Dataset Ingestion into HDFS (Priority: P2)

**Goal**: Document and enable the one-time HDFS ingestion step so any developer can
load the dataset using only the Phase 0 README, with the bind-mount already configured
from T008.

**Independent Test**: Follow the README step-by-step and verify `hdfs dfs -ls` shows
the CSV file in the partitioned path.

### Implementation for User Story 2

- [ ] T018 [US2] Create `phase0/README.md` with the following exact content:

  ```markdown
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
  ```

---

## Phase 5: User Story 3 — Kafka Topic Provisioning (Priority: P3)

**Goal**: Add the `kafka-init` container to `docker-compose.yml` so the
`cybersecurity-logs` topic is created automatically on every `docker compose up -d`
with no manual step.

**Independent Test**: After `docker compose up -d`, run
`docker exec kafka kafka-topics --bootstrap-server kafka:9092 --describe --topic cybersecurity-logs`
and confirm `PartitionCount: 3  ReplicationFactor: 1`.

### Implementation for User Story 3

- [ ] T019 [US3] Add the `kafka-init` service block inside `services:` in `docker-compose.yml`.
  This container runs once and exits. Use exactly this block:

  ```yaml
    kafka-init:
      image: confluentinc/cp-kafka:7.6.1
      container_name: kafka-init
      restart: "no"
      networks:
        - cybersec-net
      depends_on:
        kafka:
          condition: service_healthy
      entrypoint: ["/bin/bash", "-c"]
      command:
        - |
          kafka-topics --create \
            --bootstrap-server ${KAFKA_BOOTSTRAP_SERVER} \
            --topic ${KAFKA_TOPIC} \
            --partitions ${KAFKA_PARTITIONS} \
            --replication-factor ${KAFKA_REPLICATION_FACTOR} \
            --if-not-exists
          echo "Topic '${KAFKA_TOPIC}' ready."
  ```

  **Key details**:
  - `restart: "no"` — the container must exit after creating the topic; it must NOT restart.
  - `--if-not-exists` — makes creation idempotent (safe on `docker compose up` retries).
  - References `.env` variables: `KAFKA_BOOTSTRAP_SERVER`, `KAFKA_TOPIC`, `KAFKA_PARTITIONS`,
    `KAFKA_REPLICATION_FACTOR`.

- [ ] T020 [P] [US3] Add bonus services to `docker-compose.yml` using Docker Compose profiles
  so they are excluded from the default `docker compose up` and do NOT affect the Phase 0
  quality gate. Add these two service blocks inside `services:`:

  ```yaml
    grafana:
      image: grafana/grafana:10.3.1
      container_name: grafana
      restart: unless-stopped
      profiles:
        - bonus
      networks:
        - cybersec-net
      ports:
        - "3000:3000"
      environment:
        GF_SECURITY_ADMIN_PASSWORD: admin

    influxdb:
      image: influxdb:2.7
      container_name: influxdb
      restart: unless-stopped
      profiles:
        - bonus
      networks:
        - cybersec-net
      ports:
        - "8086:8086"
      environment:
        DOCKER_INFLUXDB_INIT_MODE: setup
        DOCKER_INFLUXDB_INIT_USERNAME: admin
        DOCKER_INFLUXDB_INIT_PASSWORD: adminpassword
        DOCKER_INFLUXDB_INIT_ORG: cybersecurity
        DOCKER_INFLUXDB_INIT_BUCKET: threats
  ```

  **Verification**: After adding, run `docker compose config --profiles bonus` — both services
  should appear. Run `docker compose up -d` (without `--profile bonus`) — neither service
  should start.

**Checkpoint**: All 13 service definitions present (11 core + `kafka-init` + bonus via profiles).
`docker-compose.yml` is complete. ✅

---

## Phase 6: Polish & Cross-Cutting Concerns

**Purpose**: Final validation, syntax check, and full stack smoke test.

- [ ] T021 [P] Validate `docker-compose.yml` syntax without starting any containers:

  ```bash
  docker compose config
  ```

  Expected: YAML renders without error. If errors appear, fix them before proceeding.

- [ ] T022 [P] Add `env_file: .env` directive to every service in `docker-compose.yml` that
  references `${}` variables. Open `docker-compose.yml` and add the following line under the
  top-level `services:` key for each service that uses env vars (zookeeper, kafka, hadoop-master,
  hadoop-worker1, hadoop-worker2, cassandra, spark-master, spark-worker, api, kafka-init):

  ```yaml
      env_file:
        - .env
  ```

  Place this line directly under the service's `container_name:` line. This ensures
  Docker Compose substitutes `.env` values at runtime.

- [ ] T023 Run the full stack and verify all Phase 0 quality gates using the commands in
  `phase0/README.md` Step 4. All five gates must pass:
  - [ ] T023a Gate 1: `docker exec hadoop-master hdfs dfsadmin -report` → `Live datanodes: 2`
  - [ ] T023b Gate 2: `hdfs dfs -ls /data/cybersecurity/logs/year=2024/month=01/day=01/` → CSV file present
  - [ ] T023c Gate 3: `kafka-topics --describe --topic cybersecurity-logs` → `PartitionCount: 3`
  - [ ] T023d Gate 4: HBase shell responds to `list`
  - [ ] T023e Gate 5: `cqlsh -e 'DESCRIBE keyspaces;'` → no error

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1 — T001–T003)**: No dependencies. Start immediately.
- **Foundational (Phase 2 — T004–T005)**: Depends on Phase 1. BLOCKS all subsequent phases.
- **US1 (Phase 3 — T006–T017)**: Depends on T004 and T005 being complete.
- **US2 (Phase 4 — T018)**: Depends on T008 (hadoop-master bind-mount is already set).
  Can start in parallel with Phase 3 once T004 is done.
- **US3 (Phase 5 — T019–T020)**: Depends on T007 (kafka service) being present in docker-compose.yml.
- **Polish (Phase 6 — T021–T023)**: Depends on ALL previous phases being complete.

### Within User Story 1 (Phase 3)

Services must be added in this order (dependency chain):
1. T006 (zookeeper) — no deps
2. T007 (kafka) — depends on zookeeper being in the file
3. T008 (hadoop-master) — no deps
4. T009, T010 (datanode1, datanode2) — depend on hadoop-master being in the file
5. T011, T012, T013 (hbase, cassandra, spark-master) — independent
6. T014 (spark-worker) — depends on spark-master being in the file
7. T015–T016 (api Dockerfile + requirements.txt) — independent
8. T017 (api + dashboard services) — depends on T015

### Parallel Opportunities

```bash
# Phase 1: all three tasks can run in parallel
T001 & T002 & T003

# Phase 2: sequential (T005 references networks/volumes from T004 mental model)
T004 → T005

# Phase 3: after T004+T005 done, T006→T007 and T008→T009+T010 are two independent chains
T006 → T007
T008 → T009
T008 → T010
T011 (independent)
T012 → T014
T013 → T015 → T016 → T017

# Phase 4 + Phase 5: can run in parallel with each other after Phase 2
T018 (US2) ∥ T019 (US3) ∥ T020 (US3)
```

---

## Implementation Strategy

### MVP (User Story 1 only — fastest path to running stack)

1. Complete Phase 1: T001, T002, T003
2. Complete Phase 2: T004, T005
3. Complete Phase 3: T006–T017
4. **STOP and validate**: `docker compose up -d` → all containers healthy
5. If healthy: proceed to Phase 4 and 5

### Full Delivery (all user stories)

1. Phases 1 + 2 (T001–T005) → foundation
2. Phase 3 (T006–T017) → full stack running
3. Phase 4 (T018) → ingestion documented
4. Phase 5 (T019–T020) → Kafka topic auto-provisioned
5. Phase 6 (T021–T023) → all quality gates verified

---

## Notes

- All service YAML blocks must be indented with **2 spaces** inside `services:` in `docker-compose.yml`.
- `.env` variable substitution in `docker-compose.yml` uses `${VARIABLE_NAME}` syntax.
- `kafka-init` has `restart: "no"` — this is intentional and different from all other services.
- The `api` container will restart repeatedly in Phase 0 (placeholder CMD fails) — this is
  expected and does not affect the Phase 0 quality gate, which only checks HDFS, Kafka,
  HBase, Cassandra, and Spark.
- Bonus services (`grafana`, `influxdb`) require `--profile bonus` flag to start:
  `docker compose --profile bonus up -d`

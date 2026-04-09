# Feature Specification: Phase 0 — Environment Setup & Data Ingestion

**Feature Branch**: `001-environment-setup`
**Created**: 2026-04-09
**Status**: Draft
**Input**: Read Plan.md and create a specification for the Phase 0 — Environment Setup & Data Ingestion.

## User Scenarios & Testing *(mandatory)*

### User Story 1 — Full Stack Launch (Priority: P1)

A developer runs a single command (`docker compose up -d`) from the repository root
and, within a reasonable startup time, all infrastructure services are online and
reachable with no manual configuration steps.

**Why this priority**: This is the foundational gate for every subsequent phase.
Nothing in Phase 1–4 can be developed or tested until the entire stack is healthy.
It directly satisfies the "100% Dockerized" constitution principle and the Phase 0
quality gate.

**Independent Test**: Run `docker compose up -d` on a clean machine; verify all
containers report a running/healthy state; confirm each service endpoint responds
(HDFS NameNode web UI, Kafka broker, HBase shell, Cassandra cqlsh, Spark master UI)
without any extra manual step.

**Acceptance Scenarios**:

1. **Given** a machine with Docker and docker-compose installed and the repository
   cloned, **When** the developer runs `docker compose up -d` from the project root,
   **Then** all containers start without error and reach a running/healthy state.

2. **Given** all containers are running, **When** the developer queries the HDFS
   NameNode web UI on port 9870, **Then** the NameNode reports "active" status with
   no errors.

3. **Given** all containers are running, **When** the developer runs
   `docker exec kafka kafka-topics --bootstrap-server kafka:9092 --list`,
   **Then** the command returns without error (topic provisioning covered in US3).

4. **Given** all containers are running, **When** the developer opens an HBase shell
   inside the `hbase` container, **Then** the shell connects and responds to the
   `list` command without error.

5. **Given** all containers are running, **When** the developer opens a `cqlsh`
   session inside the `cassandra` container, **Then** the shell connects and responds
   to `DESCRIBE keyspaces;` without error.

---

### User Story 2 — Dataset Ingestion into HDFS (Priority: P2)

A developer loads the raw cybersecurity log dataset into HDFS using a partitioned
directory structure so that batch Spark jobs (Phase 1) can read it efficiently.

**Why this priority**: The batch layer (Phase 1) depends entirely on data being
present in HDFS in the correct partitioned layout. Without ingestion, Phase 1
cannot start.

**Independent Test**: After running the documented ingestion commands,
`hdfs dfs -ls /data/cybersecurity/logs/` confirms at least one
`year=YYYY/month=MM/day=DD/` partition directory containing the CSV file with a
non-zero size.

**Acceptance Scenarios**:

1. **Given** the `hadoop-master` container is running and
   `cybersecurity_threat_detection_logs.csv` is available on the host, **When** the
   developer follows the documented ingestion steps (copy file into container, run
   `hdfs dfs -put`), **Then** the file appears in HDFS under the partitioned path
   `/data/cybersecurity/logs/year=YYYY/month=MM/day=DD/`.

2. **Given** the file has been uploaded, **When** the developer runs
   `hdfs dfs -ls /data/cybersecurity/logs/year=*/month=*/day=*/`,
   **Then** the command lists the CSV file with a non-zero byte count.

3. **Given** the partitioned directory structure exists, **When** a Spark job reads
   from `/data/cybersecurity/logs/` with partition pruning enabled, **Then** the job
   processes only the requested partition without scanning unrelated partitions.

---

### User Story 3 — Kafka Topic Provisioning (Priority: P3)

A developer creates the `cybersecurity-logs` Kafka topic with the required partition
count so that Phase 2 streaming producers and consumers can connect to a
pre-configured topic rather than relying on auto-creation.

**Why this priority**: Explicit topic provisioning ensures the correct partition
count (3) and replication factor (1) are set before Phase 2 begins. Auto-created
topics may use wrong defaults.

**Independent Test**: Run `kafka-topics --describe --topic cybersecurity-logs`
inside the `kafka` container and confirm 3 partitions with replication factor 1.

**Acceptance Scenarios**:

1. **Given** the `kafka` and `zookeeper` containers are running, **When**
   `docker compose up -d` completes and the `kafka-init` container finishes its
   startup routine, **Then** the `cybersecurity-logs` topic appears in
   `kafka-topics --list` output with no manual intervention.

2. **Given** the topic exists, **When** the developer runs
   `kafka-topics --describe --topic cybersecurity-logs`,
   **Then** the output shows exactly 3 partitions and replication factor 1.

---

### Edge Cases

- What happens when `docker compose up -d` is run a second time on an already
  running stack? — Containers must not be duplicated or reset; behavior must be
  idempotent.
- What happens if the dataset CSV file is missing from the expected host path during
  ingestion? — The ingestion step must fail with a clear, actionable error message;
  it must not silently create an empty HDFS directory.
- What happens if HDFS NameNode enters safe mode during startup? — The Phase 0
  README must document the `hdfs dfsadmin -safemode leave` workaround; the
  health-check step must detect and surface this state.
- What happens if the `cybersec-net` Docker network already exists from a previous
  interrupted run? — `docker compose up` must succeed without conflict.
- What happens if a container fails its health check repeatedly? — The README must
  list the expected startup order (Zookeeper before Kafka, HDFS before Spark) and
  document `depends_on` / health-check retry behavior.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST define all services (`hadoop-master`, `hadoop-worker1`,
  `hadoop-worker2`, `zookeeper`, `kafka`, `hbase`, `cassandra`, `spark-master`,
  `spark-worker`, `api`, `dashboard`) in a single `docker-compose.yml` at the
  project root, all attached to the `cybersec-net` bridge network. Every service
  image MUST use a fully pinned version tag (e.g., `confluentinc/cp-kafka:7.6.1`,
  `bitnami/spark:3.5.1`); floating tags (`:latest` or untagged) are forbidden.
  Pinned versions MUST be documented in both `docker-compose.yml` and the Phase 0
  README.
- **FR-002**: `docker compose up -d` MUST start the entire stack with no manual
  configuration step beyond having Docker and docker-compose installed. All core
  service containers MUST declare `restart: unless-stopped` so the stack
  auto-recovers from crashes and host reboots without developer intervention.
- **FR-003**: Container-to-container communication MUST use service names as
  hostnames (e.g., `hbase`, `cassandra`, `kafka`); no IP addresses may be
  hardcoded in any configuration.
- **FR-004**: The system MUST create the partitioned HDFS directory structure
  `/data/cybersecurity/logs/year=YYYY/month=MM/day=DD/` before uploading the
  dataset. HDFS NameNode metadata and DataNode block storage MUST be backed by
  named Docker volumes declared in `docker-compose.yml` so that ingested data
  survives `docker compose down` / `docker compose up` cycles without requiring
  re-ingestion.
- **FR-005**: The dataset file `cybersecurity_threat_detection_logs.csv` MUST be
  uploaded to the partitioned HDFS path via `hdfs dfs -put` from inside the
  `hadoop-master` container. The file MUST be made available to the container via a
  bind-mount of the host `./data/` directory declared in `docker-compose.yml`
  (e.g., `./data:/data/input`); no `docker cp` step is required after `docker compose up -d`.
- **FR-006**: The Kafka topic `cybersecurity-logs` MUST be created automatically by
  a dedicated `kafka-init` container defined in `docker-compose.yml` that runs
  `kafka-topics --create` on startup with `depends_on: kafka` and a health-check
  wait. The topic MUST have exactly 3 partitions and replication factor 1. No
  manual `docker exec` step is required after `docker compose up -d`.
- **FR-007**: All configuration values (port numbers, topic names, HDFS paths,
  network name, partition counts) MUST be externalised in environment variables or
  a dedicated config block; no values hardcoded inline across multiple locations.
- **FR-008**: The Phase 0 README MUST document exact verification commands for each
  service (HDFS web UI URL, `kafka-topics --list`, HBase `list`, Cassandra
  `DESCRIBE keyspaces`, Spark master UI URL) so any developer can confirm a healthy
  stack without prior knowledge.
- **FR-009**: The Phase 0 README MUST include the exact `docker exec` and
  `hdfs dfs -put` commands required to complete dataset ingestion.
- **FR-010**: Bonus service containers (`grafana`, `influxdb`) MAY be defined in
  `docker-compose.yml` but MUST NOT be required for the Phase 0 quality gate to
  pass; they can remain stopped or have `profiles` set to exclude them from the
  default `up` target.

### Key Entities

- **Docker Service**: A named container defined in `docker-compose.yml` with an
  assigned image (pinned version tag), network attachment, port mappings,
  environment variables, named volume mounts, and health-check configuration.
  Eleven core services plus one `kafka-init` container are required for Phase 0.
- **HDFS Partition Directory**: A directory path in HDFS following Hive-style
  `key=value` convention (`year=YYYY/month=MM/day=DD/`). Enables partition pruning
  in downstream Spark jobs, reducing unnecessary data scanning.
- **Kafka Topic**: A named message stream (`cybersecurity-logs`) with a fixed
  partition count (3) and replication factor (1), decoupling producers from
  consumers in the speed layer.
- **Dataset File**: `cybersecurity_threat_detection_logs.csv` — the raw Kaggle
  dataset (aryan208) stored unchanged in HDFS. No preprocessing occurs in Phase 0.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: A developer on a clean machine can run `docker compose up -d` and
  have all 11 required containers in running/healthy state within 5 minutes,
  excluding first-time image download time.
- **SC-002**: After running the documented ingestion commands, `hdfs dfs -ls`
  confirms the dataset file is present in at least one valid partition directory
  with a non-zero file size.
- **SC-003**: The `cybersecurity-logs` Kafka topic reports exactly 3 partitions
  and replication factor 1, as confirmed by `kafka-topics --describe`.
- **SC-004**: A new team member following only the Phase 0 README — with no prior
  project knowledge — can complete the full setup and pass all five service health
  checks without asking for help.
- **SC-005**: All five service health checks pass simultaneously after a single
  `docker compose up -d`: HDFS NameNode active, Kafka broker responsive, HBase
  shell operable, Cassandra cqlsh reachable, Spark master UI accessible.

## Clarifications

### Session 2026-04-09

- Q: How does `cybersecurity_threat_detection_logs.csv` reach the `hadoop-master` container for the `hdfs dfs -put` step? → A: Bind-mount host `./data/` directory into `hadoop-master` via `docker-compose.yml`; developer pre-places the file before `docker compose up -d` (no manual `docker cp` step).
- Q: Should all Docker image versions be fully pinned in `docker-compose.yml`? → A: Yes — all images pinned to specific version tags; floating tags forbidden; versions documented in `docker-compose.yml` and Phase 0 README.
- Q: How is the Kafka topic created — automated on startup or manual command? → A: Automated via a dedicated `kafka-init` container in `docker-compose.yml` with `depends_on: kafka`; no manual step after `docker compose up -d`.
- Q: Should HDFS data survive `docker compose down` / `up` cycles? → A: Yes — named Docker volumes for HDFS NameNode metadata and DataNode blocks; ingestion runs once and persists across restarts.
- Q: Should services use a restart policy in `docker-compose.yml`? → A: Yes — `restart: unless-stopped` on all core services; auto-recovers from crashes and host reboots; stopped only by explicit `docker compose down`.

## Assumptions

- The host machine has Docker Engine ≥ 24 and docker-compose plugin v2 installed.
- The dataset file `cybersecurity_threat_detection_logs.csv` is placed by the
  developer into a `./data/` directory at the repository root before running
  `docker compose up -d`. This directory is bind-mounted into `hadoop-master`
  via `docker-compose.yml`; the file is not bundled in the repository.
- Internet connectivity is available for the first `docker pull` of base images;
  subsequent runs operate fully offline.
- Replication factor 1 is acceptable for the Kafka topic given the single-broker
  Docker setup (not a production multi-broker cluster).
- The HDFS partition date used for the CSV upload defaults to `year=2024/month=01/day=01/`
  if the filename carries no date metadata; this can be adjusted in the Phase 0
  README if the dataset has a known date range.
- Bonus containers (`grafana`, `influxdb`) are defined in `docker-compose.yml`
  but excluded from the Phase 0 quality gate via Docker Compose profiles or by
  keeping them stopped.

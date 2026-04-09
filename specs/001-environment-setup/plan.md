# Implementation Plan: Phase 0 — Environment Setup & Data Ingestion

**Branch**: `001-environment-setup` | **Date**: 2026-04-09 | **Spec**: [spec.md](spec.md)
**Input**: Feature specification from `/specs/001-environment-setup/spec.md`

## Summary

Stand up the full CyberThreat Lambda System infrastructure as a single `docker compose up -d`
command. All 11 core services (Hadoop NameNode/Workers, Zookeeper, Kafka, HBase, Cassandra,
Spark, API placeholder, Dashboard placeholder) are defined in one `docker-compose.yml` with
pinned image versions, named volumes, `restart: unless-stopped`, and a `cybersec-net` bridge
network. A dedicated `kafka-init` container auto-creates the `cybersecurity-logs` topic
(3 partitions) on startup. The dataset CSV is bind-mounted into `hadoop-master` so the
developer can run `hdfs dfs -put` without a manual `docker cp` step. HDFS data persists
across restarts via named Docker volumes.

## Technical Context

**Language/Version**: YAML (docker-compose.yml), Shell (init scripts), Python 3.11 (Phase 1+)
**Primary Dependencies**: Docker Engine ≥ 24, docker-compose plugin v2,
  bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8,
  bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8,
  confluentinc/cp-zookeeper:7.6.1, confluentinc/cp-kafka:7.6.1,
  dajobe/hbase:2.1.0, cassandra:4.1.4, bitnami/spark:3.5.1,
  python:3.11-slim, nginx:1.25-alpine
**Storage**: HDFS (named volumes — namenode-data, datanode1-data, datanode2-data),
  Cassandra (named volume — cassandra-data), HBase (named volume — hbase-data)
**Testing**: Manual health-check verification via documented shell commands; no automated
  tests in Phase 0
**Target Platform**: Docker on Linux/macOS (developer workstation)
**Project Type**: Infrastructure / DevOps setup (no application code in this phase)
**Performance Goals**: Full stack healthy within 5 minutes post-image-pull
**Constraints**: Zero local installs beyond Docker; all inter-service communication over
  cybersec-net using service hostnames; all image versions pinned; restart: unless-stopped
  on all core services
**Scale/Scope**: Single-node Hadoop (1 NameNode + 2 DataNodes), single Kafka broker,
  single HBase node, single Cassandra node — development/demo scale only

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-checked after Phase 1 design.*

| Principle | Status | Notes |
|-----------|--------|-------|
| I. Lambda Architecture | ✅ PASS | Phase 0 is pure infrastructure; no layer boundaries crossed. HDFS, HBase, Cassandra, and Kafka are placed correctly for their respective layers. |
| II. Phase-First Development | ✅ PASS | Phase 0 is the prerequisite for all other phases; no prior phase dependency. |
| III. Python-First | ✅ PASS | No application code in Phase 0. First Python packages produced in Phase 1. `kafka-init` uses Kafka CLI inside the Kafka image — no Java/Scala application code. |
| IV. 100% Dockerized | ✅ PASS | Single `docker-compose.yml`; all services on `cybersec-net`; `docker compose up -d` is the sole required command. |
| V. Code Best Practices | ✅ N/A | No Python code in Phase 0. Shell init scripts follow POSIX conventions. |
| VI. Documentation | ✅ PASS | `phase0/README.md` required by FR-008/FR-009. |
| VII. Component Isolation | ✅ PASS | Each service verifiable independently via health-check commands. |
| VIII. Latency Contract | ✅ N/A | No streaming in Phase 0. |
| IX. Detection Coverage | ✅ N/A | No detection logic in Phase 0. |
| X. Storage Discipline | ✅ PASS | HDFS receives raw CSV only. Kafka topic created but empty. HBase and Cassandra defined but contain no data. No cross-layer writes. |
| XI. Simplicity | ✅ PASS | Phase 0 scope is minimal infrastructure only. No bonus services required for the quality gate. |

**No violations. Complexity Tracking table not required.**

## Project Structure

### Documentation (this feature)

```text
specs/001-environment-setup/
├── plan.md              # This file
├── research.md          # Phase 0 output
├── data-model.md        # Phase 1 output
├── quickstart.md        # Phase 1 output
├── contracts/           # Phase 1 output
│   └── storage-layout.md
└── tasks.md             # Phase 2 output (/speckit.tasks — NOT created here)
```

### Source Code (repository root)

```text
docker-compose.yml              # All 12 services (11 core + kafka-init)
.env                            # Externalised config: ports, hostnames, topic names, paths
.gitignore                      # Includes data/ directory

data/                           # Bind-mounted into hadoop-master (gitignored)
  cybersecurity_threat_detection_logs.csv   ← developer places here before up

phase0/
  README.md                     # Full setup + verification guide

common/                         # Populated in Phase 1 (Python shared utilities)
batch/                          # Populated in Phase 1
streaming/                      # Populated in Phase 2
api/                            # Populated in Phase 3
```

**Structure Decision**: Infrastructure-only layout. No Python package in Phase 0.
`docker-compose.yml` and `.env` live at the repository root per constitution Principle IV.
Phase-specific documentation goes under `phase0/README.md`. Dataset goes under `data/`
(bind-mounted, gitignored). Downstream Python packages (`common/`, `batch/`, `streaming/`,
`api/`) are created as empty placeholders now and populated in their respective phases.

## Complexity Tracking

> No constitution violations in Phase 0. Table intentionally empty.

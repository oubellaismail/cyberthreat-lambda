<!--
================================================================================
SYNC IMPACT REPORT
================================================================================
Version change: [BLANK TEMPLATE] → 1.0.0 (initial ratification)
Bump rationale: MAJOR — first population of all principles from blank template;
  establishes foundational governance for the CyberThreat Lambda System.

Modified principles:
  - N/A (initial ratification; no prior principles existed)

Added sections:
  - Core Principles I–XI (11 principles)
  - Technology Stack & Bonus Features
  - Quality Gates
  - Governance

Removed sections:
  - All placeholder [BRACKET_TOKENS] replaced with concrete content

Templates checked:
  - .specify/templates/plan-template.md ✅ — "Constitution Check" section already
    delegates to this file dynamically; no update required.
  - .specify/templates/spec-template.md ✅ — generic; no constitution-specific
    references; no update required.
  - .specify/templates/tasks-template.md ✅ — generic phase/story structure;
    no constitution-specific references; no update required.
  - .specify/templates/agent-file-template.md ✅ — generic runtime guidance
    template; technology sections are filled from plan.md at generation time;
    no update required.

Deferred TODOs: none — all fields resolved from user input.
================================================================================
-->

# CyberThreat Lambda System Constitution

## Core Principles

### I. Lambda Architecture (NON-NEGOTIABLE)

Every feature MUST fit into exactly one of the three Lambda layers: Batch, Speed,
or Serving. Layer boundaries are inviolable:

- Batch jobs MUST NOT write to Cassandra.
- Streaming jobs MUST NOT read from HBase for enrichment at query time.
- Each layer MUST be independently deployable and testable in isolation before
  integration with other layers.

Any feature that cannot be cleanly assigned to a single layer requires a documented
justification in the plan.md Complexity Tracking table before implementation begins.

### II. Phase-First Development

Implementation MUST follow the phase order defined in Plan.md:
**Phase 0 → Phase 1 → Phase 2 → Phase 3 → Phase 4**.

- Each phase MUST be verified end-to-end before the next phase begins.
- The batch layer (Phase 1) is the foundation; streaming (Phase 2) builds on top of it.
- Bonus features within a phase MUST only be attempted after the core deliverable
  of that phase is complete and its quality gate passes.

Starting a phase before the prior phase passes its quality gate is a governance
violation and MUST be documented as a deviation.

### III. Python-First (NON-NEGOTIABLE)

All code MUST be written in Python 3.x. No Java, no Scala, no Maven.

| Component         | Required Library           |
|-------------------|----------------------------|
| Spark jobs        | PySpark                    |
| Kafka producer    | kafka-python               |
| REST API          | Flask                      |
| HBase access      | happybase                  |
| Cassandra access  | cassandra-driver           |

Each phase MUST produce a self-contained Python package with a `requirements.txt`
pinning all dependency versions.

### IV. 100% Dockerized (NON-NEGOTIABLE)

Nothing runs locally. Every service MUST run as a Docker container on the
`cybersec-net` network.

- A single `docker-compose.yml` at the project root MUST define all services.
- `docker compose up` MUST bring the entire stack online with no manual steps.
- Container-to-container communication MUST use service names as hostnames
  (e.g., `hbase`, `cassandra`, `kafka`).

Any service that requires a manual setup step outside of `docker compose up` is a
constitution violation requiring documented justification.

### V. Code Best Practices (NON-NEGOTIABLE)

All Python code MUST comply with the following rules — no exceptions:

- **Style**: PEP 8 conventions enforced throughout.
- **Naming**: Every function and class MUST have a descriptive name that reflects
  its single responsibility.
- **Size**: No function exceeds 40 lines; extract helpers when needed.
- **Configuration**: No hardcoded values. All configuration (ports, hostnames,
  thresholds, topic names) MUST be externalized in `config.py` or read via
  `os.environ`.
- **Reuse**: No duplicate logic. Shared utilities (Cassandra connector, HBase
  client, schema helpers) MUST live in the `common/` package, imported by
  `batch/`, `streaming/`, and `api/`.
- **Error handling**: All exceptions MUST be caught explicitly.
  Bare `except:` clauses are forbidden.
- **Logging**: MUST use Python's `logging` module (not `print`) at level `INFO`
  minimum.
- **Dependencies**: Each Python package MUST include a `requirements.txt` pinning
  all dependency versions.

### VI. Documentation (MANDATORY)

Documentation is a first-class deliverable, not an afterthought.

- Every Python module (`.py` file) MUST have a module-level docstring explaining
  its purpose.
- Every function and class MUST have a docstring describing: what it does, its
  parameters, and its return value.
- Each phase directory MUST contain a `README.md` covering:
  - Purpose of the phase
  - How to run it (exact `docker exec` / `spark-submit` command)
  - Expected output and how to verify it
  - Configuration options (env vars / config keys)
- The project root MUST have a `README.md` with:
  - Project overview and architecture diagram (ASCII or linked image)
  - Prerequisites (Docker, docker-compose version)
  - Full startup instructions (`docker compose up` + data ingestion steps)
  - Links to each phase README
- Inline comments are REQUIRED for any non-obvious logic (regex patterns, window
  functions, scoring formulas, Cassandra TTL decisions).

### VII. Component Isolation & Testability

Each Python package (`batch/`, `streaming/`, `api/`) MUST be independently
runnable without requiring the full stack.

- PySpark jobs MUST be testable with `master=local[*]` against a small CSV sample
  before running on the cluster.
- Kafka producer and Spark Streaming consumer MUST be tested independently before
  wiring Cassandra writes.

A component that cannot be run or tested in isolation before integration is a
constitution violation.

### VIII. Latency Contract (NON-NEGOTIABLE for Speed Layer)

The speed layer has strict, non-negotiable latency requirements:

- Real-time alerts MUST be emitted within **5 seconds** of log ingestion into Kafka.
- Spark Streaming micro-batch interval MUST be **≤ 2 seconds**.
- Cassandra TTL for `active_threats` MUST be exactly **86400 seconds (24h)** —
  no exceptions, no overrides.

Any deviation from these values MUST be documented with measured justification in
the plan.md Complexity Tracking table.

### IX. Detection Coverage

The system MUST detect at minimum the following 3 distinct threat types:

| Threat Type             | Rule                                                                 |
|-------------------------|----------------------------------------------------------------------|
| Brute-force             | 5+ failed connections from same `source_ip` within 1 minute         |
| Known attack signatures | `sqlmap`, `nikto`, SQL injection patterns in `request_path`         |
| Abnormal data exfil.    | `bytes_transferred` > 10 MB in 10 seconds                           |

Bonus detections (multi-step correlation, adaptive scoring) are strictly additive.
Core detection rules MUST NOT be removed or weakened to accommodate bonus features.

### X. Storage Discipline

Storage writes MUST respect strict layer boundaries:

| Storage   | Permitted Writes                                                    | Prohibited                  |
|-----------|---------------------------------------------------------------------|-----------------------------|
| HDFS      | Raw and intermediate batch data only                                | Real-time writes            |
| HBase     | Batch views only (`ip_reputation`, `attack_patterns`, `threat_timeline`) | Speed layer writes     |
| Cassandra | Speed layer only (`active_threats`, `attack_chains`¹, `scoring_config`¹), TTL-bound | Batch writes  |

¹ Bonus tables — only after core tables are implemented.

Cross-layer storage writes are a constitution violation and MUST be explicitly
justified in the plan.md Complexity Tracking table.

### XI. Simplicity & Deliverable Alignment

Every component MUST map to a graded deliverable:

| Deliverable | Weight |
|-------------|--------|
| Code        | 40%    |
| Dashboard   | 25%    |
| Rapport     | 20%    |
| Démo        | 15%    |

- No bonus feature is built before all core deliverables are complete.
- Dashboard defaults to HTML/JS + Leaflet.js polling the Flask API.
- Grafana + InfluxDB is a bonus, not a requirement.

## Technology Stack & Bonus Features

### Approved Technology Stack

| Layer / Role       | Technology                                  |
|--------------------|---------------------------------------------|
| Language           | Python 3.x exclusively                      |
| Cluster            | Docker (`hadoop-master`, `hadoop-worker1`, `hadoop-worker2`) |
| Batch processing   | PySpark, HDFS, HBase (happybase)            |
| Speed processing   | kafka-python (producer), PySpark Streaming, Apache Cassandra (cassandra-driver) |
| Serving layer      | Flask REST API                              |
| Dashboard (primary)| HTML/JS + Leaflet.js                        |
| Dashboard (bonus)  | Grafana + InfluxDB                          |
| Dataset            | `cybersecurity_threat_detection_logs.csv` (Kaggle aryan208) |
| Shared utilities   | `common/` package (connectors, config, logging setup) |

### Bonus Features (Core MUST be complete first)

Bonus features are additive enhancements. They MUST NOT be started until the core
deliverable of their associated phase passes its quality gate.

- **Phase 2 Bonus A**: Multi-step attack correlation (recon → exploitation chain
  detection).
- **Phase 2 Bonus B**: Adaptive scoring threshold based on 24h rolling baseline.
- **Phase 4 Bonus A**: Geolocation world map with Leaflet.js + ip-api.com, pins
  colored by severity.
- **Phase 4 Bonus B**: Grafana + InfluxDB alternative dashboard.
- **Bonus Phase**: PySpark MLlib RandomForest classifier replacing rule-based
  `threat_score`.

## Quality Gates

Each phase MUST pass its quality gate before the next phase begins.

| Phase   | Gate Criteria                                                                                     |
|---------|---------------------------------------------------------------------------------------------------|
| Phase 0 | `docker compose up` succeeds; `hdfs dfs -ls` confirms data loaded; `kafka-topics --list` confirms topic exists |
| Phase 1 | HBase tables queryable; batch results present in `/data/cybersecurity/batch/`; phase README present |
| Phase 2 | Live Cassandra record written within 5s of producer send; phase README present                    |
| Phase 3 | `GET /threats/ip/{ip}` returns merged batch + speed JSON response; phase README present           |
| Phase 4 | Dashboard renders live data with auto-refresh; root README complete                               |

A quality gate failure blocks all subsequent work in that phase until the gate
passes. Gate failures MUST be recorded in the relevant phase README under a
"Known Issues" section while being resolved.

## Governance

This constitution supersedes all other practices, conventions, and preferences for
the CyberThreat Lambda System.

**Amendment procedure**: Any deviation from layer boundaries, language choice,
documentation requirements, or latency contracts MUST be:
1. Documented in the relevant `plan.md` Complexity Tracking table.
2. Reviewed against the principle being violated.
3. Approved before implementation begins (not retroactively).

**Versioning policy** (semantic versioning):
- **MAJOR**: Backward-incompatible governance/principle removal or redefinition.
- **MINOR**: New principle or section added, or materially expanded guidance.
- **PATCH**: Clarifications, wording fixes, non-semantic refinements.

**Compliance review**: All feature plans and implementation reviews MUST verify
compliance with the Constitution Check gate in `plan-template.md` before Phase 0
research begins, and again after Phase 1 design.

**Version**: 1.0.0 | **Ratified**: 2026-04-09 | **Last Amended**: 2026-04-09

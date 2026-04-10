# Feature Specification: Phase 1 — Batch Layer (Historical Analysis)

**Feature Branch**: `002-batch-layer`
**Created**: 2026-04-09
**Status**: Draft
**Input**: Read the Plan.md and create a specification for the Phase 1 — Batch Layer (Historical Analysis) page ONLY.

## User Scenarios & Testing *(mandatory)*

### User Story 1 — IP Reputation Analysis (Priority: P1)

A security analyst submits the historical log dataset for batch processing and, when
complete, can query any source IP to retrieve its threat score, total event count, and
last-seen timestamp — enabling rapid triage of whether an IP is benign, suspicious,
or malicious.

**Why this priority**: IP reputation is the most actionable output of the batch layer.
It feeds directly into the serving layer (Phase 3) and is the foundation for every
downstream threat-response decision. Without IP reputation data in the batch store,
the real-time layer (Phase 2) has no historical baseline to compare against.

**Independent Test**: Run the batch IP-reputation job against the dataset; then query
the batch store for a known-malicious IP (one with `threat_label=malicious` in the
CSV). Confirm the store returns a non-zero `threat_score`, a positive `event_count`,
and a `last_seen` timestamp matching the most recent log entry for that IP.

**Acceptance Scenarios**:

1. **Given** the dataset is loaded in the partitioned HDFS path, **When** the batch
   IP-reputation job runs to completion, **Then** the batch store contains a record
   for every distinct `source_ip` that appeared with `threat_label` of `suspicious`
   or `malicious`.

2. **Given** batch results exist in the store, **When** a query is made for a specific
   source IP, **Then** the response includes a numeric `threat_score` (≥ 0), an
   `event_count` (≥ 1), and a `last_seen` value matching the most recent log entry
   for that IP.

3. **Given** the batch job has run once, **When** it is run a second time on the same
   dataset, **Then** the batch store reflects the correct final counts without
   duplicates (idempotent behavior).

4. **Given** an IP that appears only in `threat_label=benign` rows, **When** the batch
   store is queried for that IP, **Then** either no record is returned or the record
   shows a `threat_score` of 0 — it is never classified as malicious.

---

### User Story 2 — Attack Pattern Detection (Priority: P2)

A security analyst can retrieve a catalog of detected attack patterns extracted from
historical logs — covering SQL injection, cross-site scripting, and port-scan
behavior — along with their frequency and an example occurrence, enabling the team to
understand attacker tactics and build blocking rules.

**Why this priority**: Attack patterns inform signature-based defenses. They feed the
serving layer's `/threats/patterns` endpoint (Phase 3) and give the speed layer
(Phase 2) its signature list for real-time matching. Port-scan detection also
pre-identifies reconnaissance activity before exploitation begins.

**Independent Test**: Run the batch pattern-analysis job against the dataset; then
query the batch store's attack-patterns table. Confirm that at least one SQLi-pattern
record and at least one port-scan record are present, each with an `occurrences` count
≥ 1 and a non-empty example occurrence.

**Acceptance Scenarios**:

1. **Given** the dataset contains log entries with SQL injection strings in the request
   path (e.g., `' OR 1=1`, `UNION SELECT`), **When** the batch pattern job runs,
   **Then** each distinct injection pattern appears in the batch store with an
   `occurrences` count that matches its frequency in the dataset.

2. **Given** the dataset contains log entries where one `source_ip` connects to 20 or
   more distinct destination ports within a 5-minute window, **When** the batch
   port-scan job runs, **Then** that IP's record in the `ip_reputation` table is
   updated with `is_port_scanner=true` and the observed `scanned_port_count`.

3. **Given** the dataset contains log entries with XSS strings (e.g., `<script>`) in
   the request path, **When** the batch pattern job runs, **Then** each distinct XSS
   pattern appears in the batch store with a non-empty example occurrence.

4. **Given** the batch pattern job has run, **When** a pattern record is queried,
   **Then** it includes: a unique pattern identifier, the pattern string, an
   `occurrences` count, and at least one example.

---

### User Story 3 — Threat Timeline View (Priority: P3)

A security analyst can retrieve a breakdown of threat activity by time period (per
hour), showing counts of benign, suspicious, and malicious events — enabling
identification of attack windows, peak threat hours, and anomalous spikes in
historical data.

**Why this priority**: The timeline supports the Phase 4 dashboard's attack-timeline
bar chart and gives context for interpreting real-time alerts from Phase 2. However,
the serving layer and dashboard can be partially built without it, making it lower
priority than IP reputation and pattern detection.

**Independent Test**: Run the batch timeline job against the dataset; then query the
batch store's timeline table for the date/hour with the highest total event count.
Confirm that the record contains non-zero values for at least two of the three
categories (`benign_count`, `suspicious_count`, `malicious_count`) and that the counts
sum to the actual number of log entries in that hour.

**Acceptance Scenarios**:

1. **Given** the dataset spans multiple hours, **When** the batch timeline job runs,
   **Then** the batch store contains one record per distinct date-and-hour combination
   present in the dataset.

2. **Given** a timeline record exists for a specific hour, **When** it is queried,
   **Then** the sum of `benign_count + suspicious_count + malicious_count` equals the
   total number of log entries for that hour.

3. **Given** the batch timeline job has run, **When** all timeline records are retrieved
   in chronological order, **Then** the records span the full date range of the dataset
   without gaps for hours that have at least one log entry.

---

### User Story 4 — Data Volume by Threat Type (Priority: P4)

A security analyst can retrieve the total bytes transferred grouped by threat label,
enabling quantification of data-exfiltration risk associated with each threat category.

**Why this priority**: Supports the dashboard's volume breakdown and feeds the
abnormal-exfiltration detection threshold in Phase 2. It is additive to the core
batch deliverable and does not block any other phase.

**Independent Test**: Run the batch volume job; verify the intermediate output path
in the distributed storage. Confirm it contains one row per distinct `threat_label`
value, each with a `total_bytes` column summing correctly to the dataset values.

**Acceptance Scenarios**:

1. **Given** the dataset is in partitioned storage, **When** the batch volume job runs,
   **Then** the intermediate output contains one record per distinct `threat_label`
   with the correct sum of `bytes_transferred`.

2. **Given** the intermediate output exists, **When** the `total_bytes` values are
   summed across all threat labels, **Then** the total equals the sum of all
   `bytes_transferred` values in the original dataset (no rows lost or double-counted).

---

### Edge Cases

- What happens if a `source_ip` appears in both `malicious` and `benign` rows? —
  The IP-reputation job MUST score based only on the malicious/suspicious rows; benign
  appearances must not reduce the threat score below zero.
- What happens if the HDFS input path is empty or the CSV contains only headers? —
  The batch jobs must exit cleanly with an informative log message rather than writing
  partial or corrupt data to the batch store.
- What happens if the batch job is interrupted mid-write (container restart)? —
  Intermediate results must be written atomically; re-running the job must produce
  correct output without manual cleanup.
- What happens if a `request_path` matches both SQLi and XSS patterns simultaneously?
  — Each matched pattern is recorded independently; dual matches increment counts for
  both pattern types.
- What happens if the batch store already contains records from a previous run? — Each
  job must overwrite (upsert) existing rows rather than appending, ensuring idempotent
  results.
- What happens if port-scan detection spans a partition boundary (logs near midnight)?
  — The 5-minute window is computed on the event `timestamp` column, not the HDFS
  partition date; events near a partition boundary are not dropped.
- What happens if no attack patterns are found in the dataset? — The batch store must
  contain an empty pattern table (not an error); the Phase 1 README must document this
  as a valid outcome for clean datasets.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST read the raw dataset from the partitioned HDFS path
  (`/data/cybersecurity/logs/year=YYYY/month=MM/day=DD/`) and produce batch results
  that persist across container restarts without re-ingestion.
- **FR-002**: The system MUST compute a non-negative numeric threat score for every
  distinct `source_ip` with at least one `suspicious` or `malicious` log entry using
  the formula `threat_score = (malicious_event_count × 2) + (suspicious_event_count × 1)`;
  higher scores indicate greater threat severity.
- **FR-003**: The system MUST store IP reputation results in the batch store keyed by
  `source_ip` with fields `threat_score`, `event_count`, and `last_seen`.
- **FR-004**: The system MUST detect SQL injection patterns (`' OR 1=1`, `UNION SELECT`)
  and XSS patterns (`<script>`) in the `request_path` column and store each distinct
  pattern with its `occurrences` count and at least one example occurrence.
- **FR-005**: The system MUST detect port-scan behavior defined as a single `source_ip`
  making TCP connections to 20 or more distinct destination ports within a 5-minute
  window, and update that IP's `ip_reputation` record with `is_port_scanner=true` and
  `scanned_port_count` set to the number of distinct ports observed.
- **FR-006**: The system MUST store SQLi and XSS attack pattern results in the batch
  store keyed by a unique pattern identifier, with fields `pattern`, `occurrences`,
  and `example_path`. Port-scan results are stored in `ip_reputation`, not here.
- **FR-007**: The system MUST produce a threat timeline with one record per distinct
  date-and-hour combination containing `benign_count`, `suspicious_count`, and
  `malicious_count` whose sum equals the total log entries for that hour.
- **FR-008**: The system MUST store threat timeline results in the batch store keyed by
  a `date#hour` composite key.
- **FR-009**: The system MUST write intermediate batch results (including
  volume-by-threat aggregations) to the distributed storage path
  `/data/cybersecurity/batch/` so downstream jobs can read them without re-scanning
  the raw dataset.
- **FR-010**: Each batch job MUST be independently runnable — a single job-submission
  command MUST be sufficient to run one job without requiring all other jobs to have
  run first. A failed job MUST NOT invalidate the output of successfully completed
  jobs; each job's results are valid independently and the failed job MUST be
  re-runnable in isolation to recover without re-running the full batch.
- **FR-011**: All batch jobs MUST be idempotent — running a job a second time on the
  same input MUST produce identical results and MUST NOT duplicate records in the
  batch store or output path.
- **FR-012**: Each batch job MUST produce structured log output confirming: records
  read from storage, records written to the batch store, and job execution time.
- **FR-013**: The Phase 1 README MUST document the exact job-submission command,
  expected output, and how to verify results in the batch store for each of the four
  jobs.

### Key Entities

- **IP Reputation Record**: Aggregated threat history for a single source IP.
  Attributes: source IP (identifier), threat score (malicious events × 2 + suspicious
  events × 1), event count (total malicious/suspicious events), last-seen timestamp,
  is_port_scanner flag (true if IP triggered port-scan threshold), scanned_port_count
  (distinct TCP destination ports observed within any 5-minute window).
- **Attack Pattern Record**: Unique SQLi or XSS signature extracted from log request
  paths. Attributes: pattern identifier (derived from pattern string), pattern text,
  occurrence count, example request path.
- **Threat Timeline Entry**: Hourly threat activity aggregated across all log entries.
  Attributes: date+hour composite key, benign event count, suspicious event count,
  malicious event count.
- **Volume by Threat Record**: Total data transfer grouped by threat label. Attributes:
  threat label, total bytes transferred.
- **Batch Job**: A single-purpose processing unit that reads from distributed storage,
  applies one analytical transformation, and writes results to the batch store or
  output path.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: Each batch job completes successfully on the full dataset within 10
  minutes of its individual submission on the single-node Docker cluster; a single
  job failure does not invalidate the other jobs' outputs.
- **SC-002**: After all jobs run, the batch store contains records for 100% of distinct
  `source_ip` values appearing with `suspicious` or `malicious` labels in the dataset
  (zero missing IPs).
- **SC-003**: Attack pattern records cover all distinct SQLi and XSS pattern strings
  present in the dataset, with `occurrences` counts matching the dataset frequency
  within a ±1% margin.
- **SC-004**: The threat timeline covers 100% of date-hour combinations present in the
  dataset; for every record the sum of the three counts equals the raw event count for
  that hour (zero discrepancy).
- **SC-005**: Each batch job is independently verifiable: a developer following only the
  Phase 1 README can submit a single job, check the batch store, and confirm
  correctness without running other jobs first.
- **SC-006**: Re-running any batch job a second time on unchanged input produces
  identical output records in the batch store (idempotency confirmed by comparison).

## Clarifications

### Session 2026-04-09

- Q: How is `threat_score` calculated for an IP in the `ip_reputation` table? → A: Weighted sum: `malicious_events × 2 + suspicious_events × 1`
- Q: Where should port-scan detection results be stored? → A: In `ip_reputation` as extra fields: `is_port_scanner` flag + `scanned_port_count`
- Q: What is the failure policy when one of the 4 batch jobs fails? → A: Independent failures — each job's output is valid on its own; failed job re-runnable individually

## Assumptions

- The dataset file has been successfully loaded into HDFS under the partitioned path
  (Phase 0 quality gate passed) before any Phase 1 job is submitted.
- All Docker services from Phase 0 (`hadoop-master`, `spark-master`, batch store
  container, etc.) are running and healthy before batch jobs are submitted.
- The `request_path` column contains raw URL strings suitable for regex-based pattern
  extraction without pre-processing.
- The `timestamp` column contains sortable datetime values that allow accurate 5-minute
  window computation for port-scan detection.
- Port-scan detection applies only to TCP protocol entries; UDP/ICMP scan detection
  is out of scope for Phase 1.
- The batch store tables are created by the batch jobs on first run if they do not
  already exist.
- The single-node compute cluster has sufficient memory (configured in Phase 0) to
  process the full dataset in a single pass; no sampling or tuning is required.
- Intermediate HDFS results under `/data/cybersecurity/batch/` live inside Docker
  volumes and are not committed to the repository.

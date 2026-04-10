# Contract: HBase Batch Views Schema

**Branch**: `002-batch-layer` | **Date**: 2026-04-09
**Consumers**: Phase 3 (Serving API via `happybase`), Phase 4 (Dashboard via API)

This document defines the HBase table schemas produced by Phase 1 batch jobs.
Phase 3 MUST read these tables using the exact row key formats and column names
specified here. Breaking changes to this contract require updating both Phase 1
and Phase 3 simultaneously.

---

## Table: `ip_reputation`

**Purpose**: Historical threat profile per source IP. Primary input for
`GET /threats/ip/{ip_address}` in Phase 3.

**HBase namespace**: `default`
**Column family**: `cf`

### Row Key

```
{source_ip}
```

Example: `192.168.1.100`

### Columns

| Column                    | Value type      | Example value              | Nullable |
|---------------------------|-----------------|----------------------------|----------|
| `cf:threat_score`         | Integer         | `"7"`                      | No — always present if row exists |
| `cf:event_count`          | Integer         | `"12"`                     | No |
| `cf:last_seen`            | ISO-8601 string | `"2024-01-01T14:23:00"`    | No |
| `cf:is_brute_force`       | Boolean string  | `"true"` / `"false"`       | No — defaults to `"false"` |
| `cf:max_blocked_per_min`  | Integer         | `"7"` / `"0"`              | No — `"0"` if not brute-force |
| `cf:is_exfiltration`      | Boolean string  | `"true"` / `"false"`       | No — defaults to `"false"` |
| `cf:max_bytes_per_window` | Integer         | `"15728640"` / `"0"`       | No — `"0"` if not exfiltration |
| `cf:has_tool_signature`   | Boolean string  | `"true"` / `"false"`       | No — defaults to `"false"` |

### Read Contract (Phase 3)

```python
# Phase 3 happybase read pattern
row = table.row(source_ip.encode())
threat_score      = int(row.get(b"cf:threat_score", b"0"))
event_count       = int(row.get(b"cf:event_count", b"0"))
last_seen         = row.get(b"cf:last_seen", b"").decode()
is_brute_force    = row.get(b"cf:is_brute_force", b"false") == b"true"
is_exfiltration   = row.get(b"cf:is_exfiltration", b"false") == b"true"
has_tool_sig      = row.get(b"cf:has_tool_signature", b"false") == b"true"
```

### Empty-Row Semantics

A missing row (IP not in table) means the IP has no malicious or suspicious history.
Phase 3 MUST treat a missing row as `threat_score=0`, not as an error.

---

## Table: `attack_patterns`

**Purpose**: Catalog of SQLi and XSS patterns extracted from historical logs.
Primary input for `GET /threats/patterns` in Phase 3.

**HBase namespace**: `default`
**Column family**: `cf`

### Row Key

```
{md5_hex_16}
```

16-character lowercase hex prefix of `hashlib.md5(pattern.encode()).hexdigest()`.

Example: `a3f2b1c4d5e6f7a8` (for pattern `' OR 1=1`)

### Columns

| Column           | Value type | Example value               | Nullable |
|------------------|------------|-----------------------------|----------|
| `cf:pattern`     | String     | `"' OR 1=1"`                | No |
| `cf:occurrences` | Integer    | `"342"`                     | No |
| `cf:example_path`| String     | `"/login?user=' OR 1=1--"` | No |

### Scan Contract (Phase 3)

Phase 3 retrieves all patterns via a full table scan (no row key filter):

```python
# Phase 3 scan pattern
for key, row in table.scan():
    pattern    = row.get(b"cf:pattern", b"").decode()
    occurrences = int(row.get(b"cf:occurrences", b"0"))
    example    = row.get(b"cf:example_path", b"").decode()
```

---

## Table: `threat_timeline`

**Purpose**: Hourly breakdown of benign/suspicious/malicious event counts.
Primary input for the attack timeline chart in Phase 4 dashboard and
`GET /threats/summary` in Phase 3.

**HBase namespace**: `default`
**Column family**: `cf`

### Row Key

```
{YYYY-MM-DD}#{HH}
```

Zero-padded date and hour. Lexicographic ordering equals chronological ordering,
enabling efficient range scans.

Example: `2024-01-01#09` (9 AM on 2024-01-01)

### Columns

| Column                | Value type | Example value | Nullable |
|-----------------------|------------|---------------|----------|
| `cf:benign_count`     | Integer    | `"1203"`      | No |
| `cf:suspicious_count` | Integer    | `"87"`        | No |
| `cf:malicious_count`  | Integer    | `"34"`        | No |

### Range Scan Contract (Phase 3)

Phase 3 retrieves the last 24 hours of timeline data using a row prefix scan:

```python
# Phase 3 range scan pattern (last 24h example)
rows = table.scan(row_start=b"2024-01-01#00",
                  row_stop=b"2024-01-01#24")
for key, row in rows:
    period   = key.decode()
    benign   = int(row.get(b"cf:benign_count", b"0"))
    suspicious = int(row.get(b"cf:suspicious_count", b"0"))
    malicious = int(row.get(b"cf:malicious_count", b"0"))
```

---

## Table Creation Commands (Phase 1 auto-creates on first run)

For manual verification in the HBase shell:

```
hbase shell> list
hbase shell> describe 'ip_reputation'
hbase shell> describe 'attack_patterns'
hbase shell> describe 'threat_timeline'
```

Expected describe output for each table:
```
{NAME => 'cf', BLOOMFILTER => 'ROW', IN_MEMORY => 'false', ...}
```

---

## Version Policy

This schema is at **version 1.0.0** (introduced in Phase 1).

Breaking changes (row key format changes, column renames, type changes) require:
1. A new schema version documented in this file.
2. Simultaneous update to Phase 1 batch jobs AND Phase 3 API.
3. A data migration command documented in the Phase 1 README.

Additive changes (new columns) are non-breaking and do not require a version bump.

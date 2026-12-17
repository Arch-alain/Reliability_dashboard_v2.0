# PagerDuty to ClickHouse Incident ETL Pipeline

An automated ETL pipeline that extracts incident lifecycle data, timeline events, custom fields, and analytics metrics from the **PagerDuty REST API v2**, validates payloads with **Great Expectations**, and loads them into an append-only **ClickHouse** data warehouse for downstream reliability reporting in **Metabase**.

---

## Table of Contents
1. [Architecture Overview](#architecture-overview)
2. [PagerDuty API Endpoints](#pagerduty-api-endpoints)
3. [Incident Duration Adjustments (V1 vs. V2)](#incident-duration-adjustments-v1-vs-v2)
4. [Eventual Consistency & Deduplication](#eventual-consistency--deduplication)
5. [ClickHouse Data Warehouse Models](#clickhouse-data-warehouse-models)
6. [Configuration & Environment Variables](#configuration--environment-variables)
7. [API Testing with Postman](#api-testing-with-postman)

---

## Architecture Overview

```text
PagerDuty REST API v2 ──▶ Python Extractor & GX Validation ──▶ ClickHouse (Bronze / Staging / Fact) ──▶ Metabase Dashboard
                                  │
                         dbt Transformations
```

1. **Extraction (Python):** Orchestrates batch and per-incident requests across PagerDuty REST API v2 endpoints with retry/backoff logic for rate limits (`HTTP 429`) and transient errors.
2. **Validation (Great Expectations):** Validates schema integrity, required timestamps, non-negative durations, and uniqueness before loading.
3. **Storage & Transformation (ClickHouse & dbt):**
   * **Bronze:** Append-only raw JSON snapshots (`bronze_layer.raw_pagerduty_v1`).
   * **Staging:** Parsed and deduplicated records (`staging.stg_pagerduty_incidents`).
   * **Mart:** Core incident fact table (`reliability_db.fct_pagerduty_incidents`).
4. **Visualization (Metabase):** Connects to ClickHouse for MTTR, TTA, and incident volume dashboards.

---

## PagerDuty API Endpoints

All requests require the following headers:
```http
Authorization: Token token={{api_key}}
Accept: application/vnd.pagerduty+json;version=2
Content-Type: application/json
```

| Purpose | Method & Endpoint | Key Fields Extracted | Propagation Delay |
| :--- | :--- | :--- | :--- |
| **Batch Extraction** | `GET /incidents` | `id`, `incident_number`, `status`, `priority`, `urgency`, `created_at`, `resolved_at` | Immediate (< 5s) |
| **Single Incident** | `GET /incidents/{incident_number}` | Resolves alphanumeric `id` from numeric `incident_number` | Immediate (< 5s) |
| **Timeline & TTA** | `GET /incidents/{incident_id}/log_entries` | Acknowledgement timestamps (TTA), manual duration edit audit logs | Immediate (< 5s) |
| **Custom Fields** | `GET /incidents/{incident_id}/custom_fields/values` | `category`, `application_impact`, `infrastructure_impact`, context fields | Immediate (< 5s) |
| **Raw Analytics** | `GET /analytics/raw/incidents/{incident_id}` | `seconds_to_resolve`, `user_defined_effort_seconds` (manual UI overrides) | **5–15 min (up to 24h)** |
| **Incident Notes** | `GET /incidents/{incident_id}/notes` | Fallback engineer notes explaining incidents/adjustments | Immediate (< 5s) |

> **Query Parameter Note:** PagerDuty expects repeated query keys for array filters (e.g., `&team_ids[]=P123ABC&team_ids[]=P456DEF`), not JSON arrays or comma-separated strings.

---

## Incident Duration Adjustments (V1 vs. V2)

Operational reviews occasionally require adjusting an incident's recorded resolution duration (for example, to exclude administrative delays or post-incident monitoring).

* **Legacy Approach (Version 1.0):** Duration overrides were submitted manually through a Google Form and saved in a Google Sheet, which had to be ingested into the database and propagated by rebuilding models across multiple transformation layers.
* **Current Approach (Version 2.0):** Adjustments are resolved natively at the data ingestion layer. When an incident's duration is modified in the PagerDuty Web UI, the pipeline extracts `user_defined_effort_seconds` from `GET /analytics/raw/incidents/{incident_id}` and prioritizes it over the default `seconds_to_resolve`. This eliminates manual spreadsheet tracking and ensures the latest adjusted duration flows automatically into ClickHouse.

> **Note:** PagerDuty does not provide a public API endpoint to directly modify an incident's native `user_defined_effort_seconds`; adjustments are made via the PagerDuty Web UI **Edit Incident Duration** action. Audit details for these edits are recorded in `GET /incidents/{incident_id}/log_entries`.

---

## Eventual Consistency & Deduplication

Because PagerDuty's Raw Analytics endpoint processes metrics asynchronously (5–15 minutes typical lag, up to 24 hours during peak load) and filters `GET /incidents` by `created_at` rather than `updated_at`, this pipeline uses three safeguards:

1. **Retry & Backoff:** Automatic exponential backoff respecting `Retry-After` headers for `429 Too Many Requests` and transient `5xx` errors.
2. **Rolling Lookback Window:** Scheduled runs re-ingest a rolling 3–7 day window so late UI edits are re-fetched and appended to the Bronze layer.
3. **ClickHouse `argMax` Deduplication:** Downstream staging and fact models collapse multiple ingested snapshots into the single latest record per incident using `last_ingested_at` (`ingested_at`):
   ```sql
   SELECT
       incident_number,
       argMax(actual_ttr_mins, ingested_at) AS actual_ttr_mins,
       argMax(ttr_adjustment_status, ingested_at) AS ttr_adjustment_status,
       max(ingested_at) AS last_ingested_at
   FROM bronze_layer.raw_pagerduty_v1
   GROUP BY incident_number;
   ```

---

## ClickHouse Data Warehouse Models

The warehouse follows a linear **Bronze (`N`) → Staging (`1`) → Fact (`1`)** lineage centered on the unique incident grain:

### 1. `bronze_layer.raw_pagerduty_v1` (Raw / Append-Only)
* **Engine:** `MergeTree`
* **Partition By:** `toYYYYMM(ingested_at)`
* **Order By:** `ingested_at`
* **Columns:** `ingested_at` (`DateTime('UTC')`), `raw_payload` (`String` - validated JSON)

### 2. `staging.stg_pagerduty_incidents` (Cleaned & Deduplicated)
* **Grain:** 1 row per `incident_number` (deduplicated via `argMax`)
* **Key Fields:** `incident_number`, `title`, `status`, `priority`, `urgency`, `resolver_name`, `default_ttr_mins`, `actual_ttr_mins`, `ttr_adjustment_status`, `ttr_adjustment_reason`, `category`, `application_impact`, `infrastructure_impact`, `context_source`, `last_ingested_at`

### 3. `reliability_db.fct_pagerduty_incidents` (Core Fact Table)
* **Grain:** 1 row per unique `incident_id` (`incident_number`)
* **Key Fields:** `incident_id`, `title`, `status`, `priority`, `urgency`, `resolver_name`, `tta_seconds`, `default_ttr_mins`, `actual_ttr_mins`, `actual_duration_seconds`, `is_manually_adjusted`, `ttr_adjustment_status`, `ttr_adjustment_reason`, `category`, `application_impact`, `infrastructure_impact`, `context_source`, `last_ingested_at`

---

## Configuration & Environment Variables

Create a `.env` file in your project root:

```env
PAGER_DUTY_API=your_account_level_readonly_api_key
CLICKHOUSE_HOST=localhost
CLICKHOUSE_PORT=8123
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=your_password
```

> **Permissions Tip:** Use an **Account-Level Read-Only REST API Key** rather than a personal User API Token to avoid `HTTP 403 (Code 1018: Forbidden)` errors on `/analytics/raw/incidents/{id}` and `/custom_fields/values`.

---

## API Testing with Postman

1. Import `pagerduty_etl_collection.json` into Postman.
2. Open the collection **Variables** tab and set `api_key`.
3. Run **Request 2 (`Get Single Incident`)** with any `incident_number` (e.g., `7624`). Its post-response script automatically populates `{{incident_id}}`.
4. Run **Requests 3–6** (`log_entries`, `custom_fields/values`, `analytics/raw/incidents`, and `notes`) using the saved `{{incident_id}}`.

Azure-based Retail Data Lake &amp; Data Warehouse using ADLS Gen2, Synapse Analytics, PySpark, and Dimensional Modeling.
# AlMora — Hybrid Batch & Real-Time Cloud Data Lakehouse (`CloudRetailDataLake`)

An end-to-end **Lambda-Inspired Dual-Path Cloud Data Platform** built on **Microsoft Azure** and **Microsoft Fabric**.

The architecture unifies two complementary analytical paths:

1. **Batch Medallion Path (Azure Synapse Analytics, ADLS Gen2, PySpark & Delta Lake):** Ingests raw operational files into a **Landing** zone before promoting them through **Bronze**, **Silver**, and **Gold** layers—integrating e-commerce retail transactions with omnichannel customer support operations (cases, live chats, emails, calls, workforce rosters, QA scorecards, and SLAs) into a governed **Galaxy Schema (Kimball Dimensional Model)**.
2. **Speed / Real-Time Streaming Path (Microsoft Fabric Real-Time Intelligence):** Delivers sub-minute operational visibility into live multilingual contact center queues, agent auxiliary state transitions, and live e-commerce orders using **Python Event Simulators**, **Fabric Eventstreams**, **Fabric Eventhouse (KQL Database)**, and **Real-Time Dashboards**.


   <img width="1344" height="756" alt="Gemini_Generated_Image_fugxjvfugxjvfugx" src="https://github.com/user-attachments/assets/dcce2647-d392-447b-8068-e5c7fea6821b" />



   More project details and breakdown:

   https://abd0karam.github.io/Cloud-Retail-Data-Lake-and-Data-Warehouse/


---

## Table of Contents

1. [Architecture Overview](https://www.google.com/search?q=%23architecture-overview)
2. [Tech Stack](https://www.google.com/search?q=%23tech-stack)
3. [Data Sources & Domain Coverage](https://www.google.com/search?q=%23data-sources--domain-coverage)
4. [Batch Path: Medallion Layer Breakdown](https://www.google.com/search?q=%23batch-path-medallion-layer-breakdown)
* [Landing Zone: Raw Source Staging](https://www.google.com/search?q=%23landing-zone-raw-source-staging)
* [Bronze Layer: Metadata-Driven Ingestion & Quarantine](https://www.google.com/search?q=%23bronze-layer-metadata-driven-ingestion--quarantine)
* [Silver Layer: Cleansing, Standardization & Wave Execution](https://www.google.com/search?q=%23silver-layer-cleansing-standardization--wave-execution)
* [Gold Layer: Kimball Dimensional Modeling (Galaxy Schema)](https://www.google.com/search?q=%23gold-layer-kimball-dimensional-modeling-galaxy-schema)


5. [Deep Dive: Reusable Utility Notebooks (`NB_Silver_Utils` & `NB_Gold_Utils`)](https://www.google.com/search?q=%23deep-dive-reusable-utility-notebooks-nb_silver_utils--nb_gold_utils)
6. [Speed Path: Real-Time Streaming Layer (Microsoft Fabric)](https://www.google.com/search?q=%23speed-path-real-time-streaming-layer-microsoft-fabric)
7. [Data Quality & Integrity Framework (`V1–V6`)](https://www.google.com/search?q=%23data-quality--integrity-framework-v1v6)
8. [Key Engineering Challenges & Solutions](https://www.google.com/search?q=%23key-engineering-challenges--solutions)
9. [Repository Structure](https://www.google.com/search?q=%23repository-structure)

---

## Architecture Overview

AlMora follows a **Lambda-Inspired Dual-Path Architecture** that separates historical analytical warehousing from sub-minute operational telemetry:

* **Batch Path (Historical & Analytical Depth — Azure Synapse & ADLS Gen2):**
* **Landing Zone (`/landing`):**The Landing folder acts as a CDC alternative—since we lacked administrative permissions to enable native CDC on the operational database—by storing per-run snapshots (<table_name>/<run_id>/) that capture incremental row updates via Last_Modified watermarks alongside a full list of active primary keys. This dual-Parquet snapshot setup lets downstream pipelines accurately track every row's inserts, updates, and hard deletes without modifying the source database.
* **Bronze Layer (`/bronze`):** Metadata-driven ingestion converting Landing files into raw Delta tables with audit lineage (`_batch_id`, `_ingested_at`, `_source_file`) and routing malformed rows to `/quarantine`.
* **Silver Layer (`/silver`):** Executed in dependency waves (**Wave 1 $\rightarrow$ Wave 2 $\rightarrow$ Wave 3**) via `PL_Transform_Bronze_To_Silver`, enforcing schema types, deduplication, and Delta Change Data Feed (CDF) with 1-to-1 watermark tracking inside `NB_Silver_Utils`.
* **Gold Layer (`/gold`):** Executed sequentially (**Dimensions first $\rightarrow$ Facts second**) via `PL_02_Silver_To_Gold`, building a Kimball Galaxy Schema with SCD Type 1/Type 2 dimensions (`NB_Gold_Utils`), star-schema fact upserts, `-1` unknown member fallbacks, and automated `V1–V6` quality audits.
* **Batch Consumption:** Azure Synapse Serverless SQL views over Gold Delta tables serving executive Power BI reports.


* **Speed Path (Sub-Minute Operational Telemetry — Microsoft Fabric):**
* **Event Generation (`almora_stream_simulator.py`):** Custom Python simulator streaming live JSON events across Call Center queues, Agent Aux transitions, and E-Commerce orders.
* **Streaming Ingestion (Fabric Eventstreams):** Three dedicated Eventstreams capturing custom endpoint payloads.
* **Time-Series Storage & Querying (Fabric Eventhouse / KQL Database):** Low-latency KQL ingestion and sliding-window analytics (`ago(15m)` and `ago(30m)`), with optional Lakehouse Delta persistence.
* **Live Serving (Fabric Real-Time Dashboards):** Three operational dashboards configured with a `5s` live refresh rate limit.



---

## Tech Stack

| Layer / Capability | Technologies |
| --- | --- |
| **Cloud Data Lake Storage** | Azure Data Lake Storage Gen2 (`abfss://workspace@dataengineerteam.dfs.core.windows.net/CloudRetailDataLake`) |
| **Batch Compute & Orchestration** | Azure Synapse Analytics (Apache Spark Pools `sparkpool01`, Synapse Pipelines) |
| **Batch Processing & Table Format** | PySpark, Spark SQL, Delta Lake (ACID, Time Travel, `MERGE INTO`, Change Data Feed) |
| **Control & Governance** | Delta Watermark Control Tables (`control/silver_watermark`, `control/gold_watermark`), Quarantine Storage, Automated `V1–V6` Validation Suites |
| **Real-Time Event Generation** | Python (`almora_stream_simulator.py`) |
| **Real-Time Streaming & Storage** | Microsoft Fabric Eventstreams, Microsoft Fabric Eventhouse (KQL Database) |
| **BI & Live Visualization** | Azure Synapse Serverless SQL Pool, Power BI, Microsoft Fabric Real-Time Dashboards (`5s` Live Refresh) |

---

## Data Sources & Domain Coverage

The platform integrates two cross-functional business domains across both batch and streaming pipelines:

| Domain | Batch Entities (ADLS Gen2 / Synapse) | Real-Time Streams (Microsoft Fabric) | Business Granularity & Key Metrics |
| --- | --- | --- | --- |
| **Retail Operations** | `orders`, `order_items`, `customers`, `products`, `stores` | `order_events_stream` | Order headers, line-item quantities, unit prices, discounts, live revenue by country/category/channel. |
| **Omnichannel Support** | `after_sales_case_log`, `chat_log`, `call_log`, `email_log` | `Dest_Call_Events` | Ticket lifecycle (`Opened_Datetime`, `Closed_Datetime`), resolution durations, live call volume (`Queued`, `Answered`, `Abandoned`), `SLA_Pct` (30s threshold / 80% target), `Avg_Wait_Sec`, and CSAT ratings. |
| **Workforce & Quality** | `agents`, `workforce_roster`, `queues`, `qa_scorecards`, `sla_policies` | `Dest_Aux_Events` | Agent hierarchy, supervisor/team assignments over time, live agent Aux status transitions (`Agent_ID`, `Agent_Name`, `Team_Leader`, `LOB`), queue routing, and QA audit scores. |

---

## Batch Path: Medallion Layer Breakdown

Landing Zone: Incremental Change & Key Snapshot Staging
Purpose: Acts as a lightweight CDC-alternative intake buffer (CloudRetailDataLake/landing/<table_name>/<run_id>/)—used because we lacked administrative privileges to enable native CDC on the operational source database. Instead of landing full table dumps (which live in Bronze), each pipeline run lands only two Parquet files:

delta.parquet: Contains only the newly inserted and updated rows since the last run, extracted via a Copy Data activity using the operational source's Last_Modified watermark.

active_keys.parquet (Full Primary Keys Snapshot): Contains all primary keys currently existing in the operational database at run time, allowing downstream pipelines to compare keys and detect hard deletes.

Benefits:

Avoids costly full-table extracts on every run while replicating full INSERT / UPDATE / DELETE tracking without touching source database permissions.

Isolates raw per-run Parquet snapshots in <run_id> folders for clean replayability and audit trails before merging into Bronze Delta tables.

Enables metadata-driven pipelines (PL_01_Ingest_To_Bronze) to iterate dynamically over incoming run folders and batches.



### Bronze Layer: Metadata-Driven Ingestion & Quarantine

* **Objective:** Convert staged Landing files into queryable Delta tables (`CloudRetailDataLake/bronze/<table>`) with zero business-rule distortion while capturing full ingestion lineage.
* **Key Mechanics:**
* Appends operational audit columns (`_run_id`, `_batch_id`, `_ingested_at`, `_source_file`).
* Routes corrupt records, schema mismatches, or null primary keys to `CloudRetailDataLake/quarantine/<table>` alongside error diagnostics so batch pipelines remain resilient.



### Silver Layer: Cleansing, Standardization & Wave Execution

* **Orchestration (`PL_Transform_Bronze_To_Silver`):** Runs notebooks in **dependency-ordered Waves (Wave 1 $\rightarrow$ Wave 2 $\rightarrow$ Wave 3)** so parent/lookup tables finish cleansing before dependent transactional tables execute.
* **Standardization Rules:**
* Deterministic deduplication using `Window.partitionBy(...).orderBy(...)` with `ROW_NUMBER()`.
* Whitespace trimming, case normalization (`lower(trim(...))`), timestamp parsing, and guardrails against inverted timestamps (`Closed_Datetime < Opened_Datetime`).
* **Delta Change Data Feed (`delta.enableChangeDataFeed = true`)** enabled across all Silver tables to expose `_change_type` (`insert`, `update_postimage`, `delete`) and `_commit_version` downstream.



### Gold Layer: Kimball Dimensional Modeling (Galaxy Schema)

The Gold layer implements a **Galaxy Schema** (multiple fact tables sharing conformed dimensions) executed in two sequential phases: **Dimensions first, then Facts**.

#### Conformed Dimensions (`NB_Gold_Dim_*` + `NB_Gold_Utils`)

* **Multi-Source Conformance:** When a single dimension spans multiple Silver tables (e.g., `Dim_Customer` combining customer profiles, email attributes, and loyalty status; `Dim_Agent` combining agent records and workforce roster assignments), the dimension notebook deduplicates and `LEFT JOIN`s those Silver tables into a **single unified 1-to-1 snapshot** before passing it to `NB_Gold_Utils`.
* **SCD Type 1 & Type 2 Tracking:** Tracks historical attribute changes via SHA-256 `row_hash` comparisons while updating non-tracked attributes in place, and seeds a protected **`Unknown` Member Row (`SK = -1`)**.

#### Fact Tables (`NB_Gold_Fact_*`)

* **Example (`Fact_Support_Case`):**
* **Grain:** One row per `Case_ID`, enriched via a 1:1 lookup against deduplicated `chat_log` metrics (`Chat_ID`, `Has_Linked_Chat`, `Chat_Wait_Seconds`, `Chat_Duration_Seconds`, `Chat_Rating`).
* **Star-Schema Surrogate Key Lookups:**
* **Role-Playing Dates:** Joins `Dim_Date` twice (`Opened_Date_SK` and `Closed_Date_SK`).
* **Dual Point-in-Time SCD Type 2 Range Joins:** Joins `Dim_Agent` twice (`Handled_By_Agent_SK` and `Resolved_By_Agent_SK`) using `Agent_Lookup_Date BETWEEN Effective_Start_Date AND COALESCE(Effective_End_Date, '9999-12-31')` to capture the exact supervisor/team active when the case occurred.
* **100% Referential Integrity:** Wraps every foreign surrogate key in `coalesce(..., -1)` so open cases (`Closed_Date = NULL`) or late-arriving dimensions resolve cleanly to `-1` (`UNKNOWN`).


* **Incremental Grain Upsert:** Executes an idempotent Delta `MERGE` directly on the grain key (`Case_ID`), handling inserts, status/duration updates, and source retractions (`_is_deleted = true`).



---

## Deep Dive: Reusable Utility Notebooks (`NB_Silver_Utils` & `NB_Gold_Utils`)

Both utility notebooks encapsulate repetitive Delta Lake boilerplate so individual table notebooks focus purely on business logic. Their internal design differs intentionally due to **source-to-target cardinality** (**1-to-1** in Silver vs. **Many-to-1** in Gold).

### 1. `NB_Silver_Utils` (1-to-1 Bronze $\rightarrow$ Silver Engine)

Because each Silver table maps **1-to-1** to a single Bronze source table, `NB_Silver_Utils` manages reading, merging, and advancing the watermark in a tightly coupled lifecycle:

| Function / Component | Role & Internal Mechanics |
| --- | --- |
| **`read_bronze_incremental(...)`** | Queries `control/silver_watermark` for the target Silver table's last processed `_batch_id` or Delta `_commit_version`, reads only newly landed Bronze rows, and exits cleanly (`NO_NEW_DATA`) if zero new rows exist. |
| **`deduplicate_batch(...)`** | Applies deterministic `Window.partitionBy(business_keys).orderBy(order_cols)` with `ROW_NUMBER() == 1` to eliminate intra-batch duplicates before merging. |
| **`merge_to_silver(...)`** | Initializes the target Silver Delta table (with `delta.enableChangeDataFeed = true`) on Run #1, or executes a `DeltaTable.merge()` Upsert on the primary/composite keys on Run #2+, stamping `_silver_updated_at` and `_run_id`. |
| **Coupled Watermark Update** | Immediately commits the new watermark version to `control/silver_watermark` inside the same write flow once `merge_to_silver()` succeeds, since no other upstream tables need to be coordinated. |

### 2. `NB_Gold_Utils` (Many-to-1 Silver $\rightarrow$ Gold Engine)

Because a single Gold Dimension or Fact often draws from **multiple Silver tables** (each with its own independent Delta commit version), `NB_Gold_Utils` separates **CDF reading** from **writing** and **watermark advancement**:

| Function / Component | Used By | Role & Internal Mechanics |
| --- | --- | --- |
| **`read_silver_cdf(...)`** | Dimensions & Facts | Reads Delta Change Data Feed (`readChangeFeed = true`) starting after the table's entry in `control/gold_watermark`. Filters out `update_preimage` rows, maps `_change_type == 'delete'` to `_is_deleted = True`, registers a temporary view, and returns the latest inspected commit version. Supports `exit_if_empty=False` so multi-source notebooks only exit when *all* contributing Silver CDFs are empty. |
| **`ensure_unknown_row(...)`** | Dimensions Only | Accepts a table-specific `unknown_row` dictionary (e.g., `{"Customer_SK": -1, "Customer_ID": "UNKNOWN", ...}`) and guarantees the `-1` surrogate key row exists in the Gold dimension table and is excluded from SCD expiration updates. |
| **`write_gold_dimension(...)` (SCD1 / SCD2 Engine)** | Dimensions Only | Takes the unified, deduplicated DataFrame produced by the dimension notebook along with `business_keys` (single or composite), `scd_type` (`1` or `2`), `overwrite_columns` (SCD1 columns), and `unknown_row`.<br>

<br>• **SCD Type 1:** Performs an in-place Delta `MERGE` (Update/Insert) on `business_keys`.<br>

<br>• **SCD Type 2:** Computes a combined SHA-256 `row_hash` across all tracked attributes; when `row_hash` changes, expires the active Gold row (`Is_Current = False`, `Effective_End_Date = current_timestamp()`) and inserts a new active version (`Is_Current = True`, `Effective_End_Date = '9999-12-31'`) with a newly generated Surrogate Key (`*_SK`), while updating `overwrite_columns` in place. |
| **`advance_watermark(...)`** | Dimensions & Facts | Called in the **final cell** of every Gold notebook *after* the Gold Delta `MERGE` and `V1–V6` quality checks succeed. Iterates over the `source_versions` dictionary (`{silver_table: latest_version}`) and atomically updates `control/gold_watermark` for all contributing Silver sources together. |

> **Why Fact `MERGE` Stays Outside `NB_Gold_Utils`:** Unlike Dimensions—which share a uniform lifecycle (`SK` generation, `-1` unknown row, `row_hash` SCD2)—each Fact table has unique star-schema lookups (role-playing dates, point-in-time SCD2 range joins) and distinct mutation rules (upserts vs. append-only vs. source deletes). Keeping the final `DeltaTable.merge()` on the grain key inside each `NB_Gold_Fact_*` notebook preserves full control over `_change_type` handling per fact table.

---

## Speed Path: Real-Time Streaming Layer (Microsoft Fabric)

### 1. Role in Overall Architecture

* Forms the **Speed (Real-Time) Path** of AlMora's **Hybrid Batch & Real-Time Cloud Platform (Lambda-Inspired Dual-Path Architecture)**, complementing the Azure Synapse Batch Medallion pipeline.
* Provides **sub-minute operational visibility** into live Call Center queues, Agent Aux/status transitions, and real-time Retail orders.

### 2. Event Generation (Source)

A custom Python Event Simulator (`almora_stream_simulator.py`) generates live JSON event streams across three operational domains:

* **Call Events:** Live call lifecycle metrics (`Queued`, `Answered`, `Abandoned`, `SLA_Pct` evaluated against a **30s threshold / 80% target**, and `Avg_Wait_Sec`) across **4 multilingual BPO queues**:
* `Egypt | Arabic`
* `Spain | Spanish`
* `Italy | Italian`
* `Germany | German`


* **Agent Aux Events:** Real-time agent state and roster updates (`EventTime`, `Agent_ID`, `Agent_Name`, `Team_Leader`, `LOB`).
* **Order Events:** Live e-commerce order transactions capturing revenue, country, product category, and sales channel.

### 3. Ingestion Layer (Microsoft Fabric Eventstreams)

Three dedicated Microsoft Fabric Eventstreams ingest JSON payloads from custom endpoints and route them to their target KQL tables:

| Domain | Fabric Eventstream / Source | Target Destination Table |
| --- | --- | --- |
| **Call Center Queues** | `AlMora_Calls_Eventstream` | `Dest_Call_Events` |
| **Agent Aux Transitions** | `AlMora_Aux_Source` | `Dest_Aux_Events` |
| **Live E-Commerce Orders** | Orders Eventstream | `order_events_stream` |

### 4. Storage & Query Engine (Microsoft Fabric Eventhouse / KQL Database)

* All three Eventstreams land directly in a **Microsoft Fabric Eventhouse (KQL Database)** for low-latency time-series ingestion and querying (with optional Lakehouse Delta persistence).
* Queries leverage sliding KQL time windows (**`ago(15m)`** and **`ago(30m)`**) for live aggregations, per-minute time-bucketing (`bin(EventTime, 1m)`), and top-N latest event feeds.

### 5. Serving & Visualization (3 Microsoft Fabric Real-Time Dashboards)

All three dashboards are configured with **Live Refresh (`5s` refresh rate limit)** for near-instant operational monitoring:

1. **`AlMora - Real-Time Call Monitoring (RCM)` (3 Tiles):**
* **Live Call Volume per Minute (Last 30m):** Time-series breakdown of `Queued`, `Answered`, and `Abandoned` calls.
* **Queue Performance Monitor (Last 15m):** Live `SLA_Pct` and `Avg_Wait_Sec` across the 4 multilingual queues.
* **Call KPIs:** Real-time summary metrics for active floor management.


2. **`AlMora - Live Agent Aux Monitor` (3 Tiles):**
* Live Agent Roster & Aux Status breakdown grouped by **Agent**, **Team Leader**, and **Line of Business (`LOB`)**.


3. **`AlMora - Live Orders Monitor` (6 Tiles on `order_events_stream`, `ago(15m)` window):**
* `Live Order KPIs (15m)` (1x4 Multi-stat card)
* `Orders Per Minute (15m)`
* `Live Revenue by Country (15m)`
* `Revenue by Product Category (15m)`
* `Orders by Channel (15m)`
* `Latest 10 Live Orders`



---

## Data Quality & Integrity Framework (`V1–V6`)

Every Gold batch pipeline run executes an automated 6-point verification suite (`Cell 7`) before advancing the watermark:

1. **`V1` — Completeness (Row Parity):** Verifies `Gold row count == Silver primary source row count` (`Diff = 0`), confirming zero row fan-out from multi-table joins.
2. **`V2` — Grain Uniqueness:** Confirms zero duplicate grain keys (e.g., `GROUP BY Case_ID HAVING COUNT(*) > 1` returns `0`).
3. **`V3` — Non-Null Foreign Surrogate Keys:** Asserts `0` `NULL` values across all Surrogate Key columns (`Opened_Date_SK`, `Closed_Date_SK`, `Customer_SK`, `Queue_SK`, `Channel_SK`, `Handled_By_Agent_SK`, `Resolved_By_Agent_SK`).
4. **`V4` — `-1` (`UNKNOWN`) Orphan Audit:** Tracks exact counts of rows mapped to `-1` per dimension (validating expected business states such as open cases having `Closed_Date_SK = -1`).
5. **`V5` — Domain Validity Guardrails:** Verifies zero negative durations (`Case_Duration_Minutes < 0` or `Chat_Duration_Seconds < 0`).
6. **`V6` — Visual Sanity Sample:** Logs sample output rows for rapid run-history inspection.

---

## Key Engineering Challenges & Solutions

1. Detecting Hard Deletes from an Incremental Operational Source
Challenge: The operational source database performs hard deletes without soft-delete flags or native CDC logs, meaning standard Last_Modified watermark queries alone could never detect deleted rows.

Solution: Designed a dual-Parquet Landing snapshot pattern per <table_name>/<run_id>/ folder—one Parquet file capturing incremental rows via Last_Modified watermarks, and a second Parquet file capturing all active primary keys—enabling Silver to reconcile missing keys and propagate _is_deleted = True through Silver CDF into Gold.

### 2. Asynchronous Updates Across Multi-Source Silver CDFs

* **Challenge:** In `Fact_Support_Case` (and multi-source dimensions), secondary tables such as `chat_log` can receive late updates (e.g., a post-chat CSAT rating) hours or days after `after_sales_case_log` was last updated. Exiting when the primary CDF is empty—or joining only incremental slices—would either miss the update or overwrite primary attributes with `NULL`.
* **Solution:** Configured `read_silver_cdf(..., exit_if_empty=False)` across all contributing Silver tables, exited only when *all* incremental views were empty, and unioned changed keys across sources to re-fetch their complete current rows from full Silver tables before joining.

### 3. Row Fan-Out from 1-to-Many Secondary Logs

* **Challenge:** A single support case could have multiple chat records or duplicate batch retries in `chat_log`, which would multiply rows in `Fact_Support_Case` and violate grain uniqueness during `MERGE`.
* **Solution:** Applied deterministic window deduplication (`ROW_NUMBER() OVER (PARTITION BY Case_ID ORDER BY Finish_Time DESC, Batch_ID DESC)`) on `chat_log` prior to the `LEFT JOIN`, enforcing a strict 1-to-1 relationship at the `Case_ID` grain.

### 4. Historical Accuracy for Agent Transfers & Supervisor Changes

* **Challenge:** Standard equality joins (`s.Agent_ID = dim_agent.Agent_ID`) against an SCD Type 2 dimension either duplicate fact rows across historical versions or misattribute past cases to an agent's current team/supervisor.
* **Solution:** Implemented point-in-time range joins matching `Agent_ID` where `Agent_Lookup_Date` falls between `Effective_Start_Date` and `COALESCE(Effective_End_Date, '9999-12-31')`, ensuring historical attribution remains accurate.

### 5. Inverted Timestamps & Open Case Nulls

* **Challenge:** Raw operational logs occasionally contained `Closed_Datetime < Opened_Datetime` or `NULL` close dates for active tickets, producing negative durations or `NULL` foreign keys.
* **Solution:** Guarded duration calculations with explicit `Closed_Datetime >= Opened_Datetime` checks (defaulting anomalies to `NULL`) and routed missing dates/agents to the `-1` (`UNKNOWN`) surrogate key.

### 6. Bridging Historical Warehousing with Sub-Minute Floor Monitoring

* **Challenge:** Batch Medallion pipelines optimize for transactional accuracy, SCD Type 2 history, and complex multi-table joins, which cannot serve 5-second live floor KPIs (such as queue abandonment spikes or agent Aux bottlenecks).
* **Solution:** Implemented a dual-path Lambda-inspired architecture pairing Azure Synapse Delta Lakehouse batch processing with Microsoft Fabric Eventstreams, Eventhouse (KQL), and `5s` live-refresh Real-Time Dashboards.

---

## Project Components

```text
CloudRetailDataLake/
├── landing/                                  # Raw source file staging zone (CSV/JSON)
├── quarantine/                               # Malformed/rejected records with error diagnostics
├── control/
│   ├── silver_watermark/                     # 1:1 Bronze-to-Silver watermark state
│   └── gold_watermark/                       # Many-to-1 Silver-to-Gold CDF commit versions
├── pipelines/
│   ├── PL_01_Ingest_To_Bronze.json           # Metadata-driven Landing -> Bronze ingestion
│   ├── PL_Transform_Bronze_To_Silver.json    # Wave 1 -> Wave 2 -> Wave 3 orchestration
│   └── PL_02_Silver_To_Gold.json             # Dimensions first -> Facts second
├── notebooks/
│   ├── utils/
│   │   ├── NB_Silver_Utils.ipynb             # 1:1 Bronze reader, dedup, Delta MERGE & watermark
│   │   └── NB_Gold_Utils.ipynb               # Multi-CDF reader, SCD1/SCD2 engine, -1 row & watermark
│   ├── silver/
│   │   └── NB_Silver_*.ipynb                 # Domain cleansing & standardization notebooks
│   └── gold/
│       ├── dimensions/
│       │   ├── NB_Gold_Dim_Date.ipynb
│       │   ├── NB_Gold_Dim_Customer.ipynb
│       │   ├── NB_Gold_Dim_Product.ipynb
│       │   ├── NB_Gold_Dim_Store.ipynb
│       │   ├── NB_Gold_Dim_Agent.ipynb
│       │   └── NB_Gold_Dim_Queue_Channel.ipynb
│       └── facts/
│           ├── NB_Gold_Fact_Sales.ipynb
│           ├── NB_Gold_Fact_Order_Items.ipynb
│           ├── NB_Gold_Fact_Email_Event.ipynb
│           ├── NB_Gold_Fact_Agent_Daily.ipynb
│           └── NB_Gold_Fact_Support_Case.ipynb

├── streaming/
│   ├── almora_stream_simulator.py            # Python JSON event generator (Calls, Aux, Orders)
│   └── kql_queries/                          # Fabric Eventhouse sliding-window KQL scripts
├── sql/
│   └── serverless_gold_views.sql             # External views for Synapse Serverless & Power BI
└── README.md

```

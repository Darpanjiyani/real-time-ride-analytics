# Real-Time Ride Analytics Pipeline

End-to-end streaming data pipeline for a ride-hailing service: a FastAPI booking app publishes ride events to **Azure Event Hubs**, a **Databricks Lakeflow Declarative Pipeline** ingests them with **Spark Structured Streaming over Kafka**, and the data flows through a bronze → silver → gold medallion architecture into a **star schema** with **SCD Type 1 and Type 2** dimensions built by **Auto CDC**.

![CI](https://github.com/darpanjiyani/real-time-ride-analytics/actions/workflows/ci.yml/badge.svg)

## The problem

A ride-hailing business makes decisions minute by minute: where to send drivers, when to switch on surge pricing, which city is seeing a spike in cancellations. A nightly batch report answers those questions a day late. Streaming ride events into analytics brings its own engineering problems:

- **Two sources, one truth.** Years of historical rides sit in files, while new rides arrive as a live event stream. Analysts need both in one table with the same schema and the same quality rules.
- **Events are messy.** Payloads can be malformed, fares can be negative, a cancelled ride can arrive without a reason. Dropping bad events silently hides problems, but letting them through corrupts KPIs.
- **Late and replayed events.** Streams deliver out of order and sometimes twice. A naive upsert lets an older event overwrite newer data.
- **Reference data changes.** When a city record is corrected (here, "Los Angelas" → "Los Angeles"), past rides should still report the old version while new rides use the new one. That needs history, not an overwrite.
- **Streaming state can grow without limit** if the pipeline deduplicates on high-cardinality keys.

## The solution at a glance

- A **FastAPI booking app** generates realistic ride events and publishes them in batches to **Azure Event Hubs** over its Kafka endpoint.
- A single **Databricks Lakeflow Declarative Pipeline**:
  - reads the stream with **Spark Structured Streaming** and merges it with a one-time historical backfill
  - validates every ride with **data-quality expectations** and sends unparseable payloads to a **quarantine** table
  - enriches rides with six lookup tables
  - builds a **star schema** with **Auto CDC**: SCD Type 1 dimensions, an **SCD Type 2** location dimension, and a fact table sequenced by event time
- An hourly **city KPI** materialized view sits on top for dashboards.
- The whole thing deploys with **Databricks Asset Bundles**, and **GitHub Actions** CI runs the tests.

## Architecture

```mermaid
flowchart LR
    subgraph Producer["Producer (Python)"]
        A[FastAPI booking app] --> B[Ride event generator]
        B --> C[Batched Event Hubs producer]
    end

    C -->|Kafka protocol| D[(Azure Event Hubs)]
    V[(UC Volume<br/>lookup JSON +<br/>historical rides)] --> BR2

    subgraph Databricks["Databricks Lakeflow Declarative Pipeline"]
        D --> BR1[bronze.rides_raw]
        BR2[bronze.map_* + bulk_rides]
        BR1 --> S1[silver.stg_rides<br/>expectations]
        BR2 -->|one-time backfill flow| S1
        BR1 -->|unparseable JSON| Q[silver.rides_quarantine]
        S1 --> S2[silver.silver_obt<br/>watermarked stream-static joins]
        BR2 -->|6 lookup tables| S2
        S2 --> G1[gold.dim_* SCD1]
        S2 --> G2[gold.dim_location SCD2]
        S2 --> G3[gold.fact_rides]
        G3 --> G4[gold.city_hourly_metrics]
        G2 --> G4
    end
```

| Layer | Tables | What happens |
|---|---|---|
| **Bronze** | `rides_raw`, `bulk_rides`, `map_*` | Raw Kafka payloads with partition/offset metadata; lookup reference data; one-time historical load |
| **Silver** | `stg_rides`, `rides_quarantine`, `silver_obt` | Backfill + live stream merged via two append flows; JSON parsed to a typed schema; data-quality expectations; enrichment with 6 lookup tables |
| **Gold** | `dim_passenger`, `dim_driver`, `dim_vehicle`, `dim_payment`, `dim_booking`, `dim_location`, `fact_rides`, `city_hourly_metrics` | Star schema via Auto CDC (SCD1 + SCD2), plus an hourly city KPI materialized view |

## How it's implemented

1. **Producer:** [`producer/`](producer/)
   - [`data_generator.py`](producer/data_generator.py) builds realistic rides from the lookup tables in `data/`.
   - [`event_hub_producer.py`](producer/event_hub_producer.py) sends them to Event Hubs in batches at a controllable rate. It has a CLI and a `DRY_RUN` mode, so it runs without Azure.
   - [`app.py`](producer/app.py) is a FastAPI booking UI (`/book`), with a `/simulate?count=N` endpoint for load and a `/health` endpoint.
2. **Bronze:** [`01_bronze_ingest.py`](databricks/pipeline/transformations/01_bronze_ingest.py)
   - Reads Event Hubs through the Kafka connector (SASL_SSL, `startingOffsets=earliest`) into `bronze.rides_raw`, keeping each event's partition and offset.
   - The lookup tables and historical rides are loaded from a Unity Catalog Volume by [`setup/01_load_bronze.py`](databricks/setup/01_load_bronze.py).
3. **Silver staging:** [`02_silver_rides.py`](databricks/pipeline/transformations/02_silver_rides.py)
   - `stg_rides` is one streaming table fed by two `append_flow`s: `rides_backfill` and `rides_live_stream`.
   - JSON is parsed against the typed schema in [`utilities/schemas.py`](databricks/pipeline/utilities/schemas.py). Hard rules drop rows (`expect_all_or_drop`) and soft rules record warnings (`expect_all`).
   - Payloads that fail to parse go to `rides_quarantine`.
4. **Silver OBT:** [`03_silver_obt.sql`](databricks/pipeline/transformations/03_silver_obt.sql)
   - Stream-static joins attach all six lookup tables to each ride, so a lookup change such as a city rename is picked up by new rides.
   - This SQL is generated by [`tools/render_silver_obt.py`](tools/render_silver_obt.py), so don't edit it by hand.
5. **Gold star schema:** [`04_gold_star_schema.py`](databricks/pipeline/transformations/04_gold_star_schema.py)
   - A small factory builds five SCD1 dimensions with `create_auto_cdc_flow` sequenced by `booking_timestamp`.
   - `dim_location` is SCD2, keyed on `city_id` and sequenced by the city's `updated_at`.
   - `fact_rides` is keyed on `ride_id`.
6. **Gold KPIs:** [`05_gold_aggregates.py`](databricks/pipeline/transformations/05_gold_aggregates.py)
   - `city_hourly_metrics` joins facts to the **current** SCD2 city version (`__END_AT IS NULL`).
   - It reports total and completed rides, cancellation rate, gross revenue, average fare, surge and rating per city per hour.
7. **Validation:** [`analysis/validate_pipeline.sql`](databricks/analysis/validate_pipeline.sql) runs seven post-run checks: row counts per layer, one row per `ride_id` in the fact, the SCD2 history for the renamed city, exactly one current row per city, orphan facts, expectation results from the event log, and a sample of the dashboard aggregate.

## Tech stack

Python · FastAPI · Azure Event Hubs (Kafka endpoint) · Databricks Lakeflow Declarative Pipelines · Spark Structured Streaming · Delta Lake · Unity Catalog · Auto CDC (SCD1/SCD2) · Jinja · Databricks Asset Bundles · pytest · GitHub Actions

## Design decisions and trade-offs

- **Backfill + live stream into one table.** `stg_rides` is a single streaming table fed by two `append_flow`s, so historical and real-time rides share one schema and one set of quality rules.
- **Data-quality expectations.** Hard rules (`ride_id`/`booking_timestamp` not null, fare ≥ 0, distance > 0) drop rows; soft rules (rating range, cancelled rides have a reason, fare components add up, dropoff after pickup) are recorded as warnings. Pass/fail counts show in the pipeline UI and event log.
- **Quarantine instead of silent loss.** Events whose JSON fails to parse land in `rides_quarantine` with their Kafka offset for debugging.
- **Correct CDC sequencing.** Every Auto CDC flow sequences by an event-time column (`booking_timestamp`, or the city's `updated_at` for SCD2), so late or replayed events never overwrite newer data.
- **Bounded streaming state.** No `dropDuplicates` on high-cardinality UUID keys (that state grows forever); Auto CDC already upserts by key.
- **Config-driven SQL.** The 7-table silver join is declared once in `tools/render_silver_obt.py` and rendered with Jinja; CI fails if the generated SQL is stale.
- **No secrets in code.** The Event Hubs connection string comes from a Databricks secret scope; raw files load from a Unity Catalog Volume instead of SAS-token URLs.

## Project structure

```
├── producer/                    # runs locally
│   ├── app.py                   # FastAPI booking UI + /simulate load endpoint
│   ├── data_generator.py        # realistic synthetic rides
│   ├── event_hub_producer.py    # batched producer + CLI, DRY_RUN mode
│   └── templates/
├── databricks/
│   ├── setup/                   # catalog/schemas, bronze load, SCD2 demo
│   ├── pipeline/
│   │   ├── transformations/     # 01 bronze → 05 gold (pipeline source files)
│   │   └── utilities/schemas.py
│   └── analysis/validate_pipeline.sql
├── tools/render_silver_obt.py   # Jinja generator for the silver OBT SQL
├── data/                        # lookup tables, historical rides, SCD2 update
├── tests/                       # pytest suite (generator, producer, API, SQL)
├── databricks.yml               # Asset Bundle for deploying the pipeline
└── .github/workflows/ci.yml
```

## Running it

### 1. Local producer (no Azure needed)

```bash
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                 # DRY_RUN=true by default

pytest                               # 18 tests
python -m producer.event_hub_producer --count 5 --dry-run
uvicorn producer.app:app --reload    # open http://127.0.0.1:8000
```

### 2. Azure Event Hubs

1. Create an Event Hubs namespace (Standard tier or above, required for the Kafka endpoint) and an event hub named `rides`.
2. Create a shared access policy with **Send** + **Listen** and copy its connection string.
3. Put it in `.env`, set `DRY_RUN=false`, then stream events:
   ```bash
   python -m producer.event_hub_producer --count 1000 --batch-size 50 --rate 20
   ```

### 3. Databricks

1. Run `databricks/setup/00_setup_catalog.sql`.
2. Upload the `data/` folder (including `data/updates/`) to the `rides.bronze.raw` Volume.
3. Run `databricks/setup/01_load_bronze.py`.
4. Store the connection string as a secret:
   ```bash
   databricks secrets create-scope ride-analytics
   databricks secrets put-secret ride-analytics eventhub-connection-string
   ```
5. Deploy and run the pipeline:
   ```bash
   databricks bundle deploy -t dev --var="eventhub_namespace=<your-namespace>"
   databricks bundle run ride_analytics_pipeline -t dev
   ```
   (Or create a pipeline in the UI with `databricks/pipeline` as the root folder and the configuration keys listed in `databricks.yml`.)
6. Run `databricks/analysis/validate_pipeline.sql`.

### 4. See SCD Type 2 in action

`map_cities.json` ships with a typo, "Los Angelas". Run `databricks/setup/02_apply_city_update.py` to correct it, send new rides, and re-run the pipeline. `gold.dim_location` now holds two rows for `city_id = 2`: the old one end-dated, the new one current.

## Credits

Based on [Ansh Lamba's Uber data engineering tutorial](https://youtu.be/5KIbhHo6GJA). Extended with: CDC sequencing and fact-grain fixes, data-quality expectations and a quarantine table, batched producer with dry-run mode and CLI, realistic data generation, an hourly KPI materialized view, a Jinja SQL generator with stale-check, secret-scope/Volume-based configuration, a pytest suite, CI, and an Asset Bundle for deployment.

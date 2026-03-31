# SF Fire Incident Analytics Platform

> End-to-end data warehouse for 6M+ San Francisco 911 fire dispatch records — built with dbt, Airflow, PostgreSQL, and Docker.

---

## Architecture

```
SF Fire CSV (data.sfgov.org)
        │
        ▼
┌─────────────────┐
│  Airflow DAG    │  Daily schedule · data quality checks · Slack alerts on failure
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   PostgreSQL    │  raw schema → staging views → warehouse tables → marts
│  (Dockerised)   │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   dbt models    │  Star schema · surrogate keys · macros · 20+ tests
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│ Metabase / SQL  │  Response time dashboards · neighbourhood heatmaps
└─────────────────┘
```

## Star Schema

```
                   dim_date
                      │
dim_unit ──── fact_incidents ──── dim_location
                      │
              dim_call_type
                      │
                   dim_time
```

**Fact table:** `fact_incidents` — one row per dispatch unit per incident  
**Measures:** `response_time_secs`, `on_scene_time_secs`, `available_time_secs`, `unit_count`

## dbt Model Layers

| Layer | Materialisation | Purpose |
|-------|----------------|---------|
| `staging/` | View | Clean & cast raw types, parse timestamps |
| `dimensions/` | Table | Surrogate keys, slowly-changing attributes |
| `facts/` | Table | Joined fact table with FK references |
| `marts/` | Table | Aggregated analytics for BI consumption |

## Key dbt Features Used

- **Surrogate keys** via `dbt_utils.generate_surrogate_key`
- **Custom macro** `classify_response_time()` — reusable response time bucketing
- **Generic tests** — `not_null`, `unique`, `accepted_values` on all dimension keys
- **Singular test** — `assert_response_time_positive.sql` catches bad ETL data
- **Source freshness** checks on raw table

## Marts

| Mart | Description |
|------|-------------|
| `mart_response_times` | Avg + P90 response time by month, call type, neighbourhood |
| `mart_neighborhood_activity` | Incident volume and priority breakdown by district |
| `mart_unit_performance` | Unit-level availability and on-scene efficiency |

## Quick Start

### Prerequisites
- Docker + Docker Compose
- Python 3.9+
- `pip install dbt-postgres dbt-utils`

### 1. Clone and start infrastructure

```bash
git clone https://github.com/YOUR_USERNAME/sf-fire-analytics.git
cd sf-fire-analytics
docker-compose up -d
```

### 2. Download the dataset

```bash
curl -o data/sf_fire_raw.csv \
  "https://data.sfgov.org/api/views/nuek-vuh3/rows.csv?accessType=DOWNLOAD"
```

### 3. Run the pipeline

```bash
# Option A: via dbt directly
cd dbt
dbt debug          # verify connection
dbt run            # build all models
dbt test           # run all tests
dbt docs generate  # build documentation site
dbt docs serve     # open at http://localhost:8080

# Option B: via Airflow (full orchestration)
# Open http://localhost:8080 (admin / admin)
# Trigger the 'sf_fire_pipeline' DAG
```

### 4. Query the marts

```sql
-- Top 10 slowest neighbourhoods by avg response time
SELECT neighbourhood, avg_response_min
FROM marts.mart_response_times
WHERE year = 2023
ORDER BY avg_response_min DESC
LIMIT 10;
```

## Project Structure

```
sf-fire-analytics/
├── docker-compose.yml
├── data/                         # raw CSVs (gitignored)
├── airflow/
│   └── dags/
│       └── sf_fire_pipeline.py   # ingest + dbt DAG
└── dbt/
    ├── dbt_project.yml
    ├── profiles.yml
    ├── models/
    │   ├── staging/
    │   │   └── stg_fire_incidents.sql
    │   ├── dimensions/
    │   │   ├── dim_date.sql
    │   │   ├── dim_time.sql
    │   │   ├── dim_location.sql
    │   │   ├── dim_call_type.sql
    │   │   └── dim_unit.sql
    │   ├── facts/
    │   │   └── fact_incidents.sql
    │   └── marts/
    │       ├── mart_response_times.sql
    │       ├── mart_neighborhood_activity.sql
    │       └── mart_unit_performance.sql
    ├── macros/
    │   └── classify_response_time.sql
    └── tests/
        └── assert_response_time_positive.sql
```

## Tech Stack

| Tool | Version | Role |
|------|---------|------|
| Apache Airflow | 2.8 | Orchestration + scheduling |
| dbt-core | 1.7 | Transformation + testing |
| PostgreSQL | 15 | Warehouse |
| Docker Compose | v2 | Local infrastructure |
| dbt-utils | 1.1 | Surrogate keys + helpers |

## Resume Bullets (copy-paste ready)

```
• Designed star schema data warehouse (5 dims, 1 fact) for 6M+ SF 911 fire dispatch
  records using dbt with full test coverage and auto-generated documentation

• Built custom dbt macro for response time classification, reused across 3 mart models,
  reducing duplicated SQL by ~40 lines

• Orchestrated daily incremental pipeline via Apache Airflow with dbt test failures
  as hard blockers before downstream mart refresh

• Computed P90 response time by neighbourhood and call type, surfacing districts with
  consistently slow emergency response for operational review
```

## Dataset

Source: [SF Fire Department Calls for Service](https://data.sfgov.org/Public-Safety/Fire-Department-Calls-for-Service/nuek-vuh3)  
Size: ~6M rows · Updated daily · Public domain

## License

MIT

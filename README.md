# 🌦️ Weather Data Pipeline

![Python](https://img.shields.io/badge/Python-3.10-285780?logo=python&logoColor=white) ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-336791?logo=postgresql&logoColor=white) ![Flask](https://img.shields.io/badge/Flask-API-08675F?logo=flask&logoColor=white)

[Run locally](#run-locally) · [Query the API](#query-the-api) · [Inspect the aggregation](src/components/data_analysis.py)

[Example](#try-the-example) · [Architecture](#from-station-files-to-annual-summaries) · [Setup](#run-locally) · [Trade-offs](#trade-offs)

## Project overview

Compare a station’s daily observations with its annual temperature and precipitation summaries. The batch job loads tab-separated files into PostgreSQL. A separate Flask API serves both levels of detail.

## Results and demonstration

### Try the example

Use one station and one year to compare daily observations with the annual summary. Check that the station ID matches and that missing readings are excluded from the aggregate.

### Query the API

Open [Swagger UI](http://localhost:5000/swagger/) or run these requests from another terminal.

```bash
curl 'http://localhost:5000/api/weather?page=1&per_page=2'
curl 'http://localhost:5000/api/weather/stats?page=1&per_page=2'
```

Both [routes](src/api/routes.py) return `total`, `page`, `per_page`, and `data`. Filter either route with `station_id`. The daily route also accepts `date=2024-01-01`. For a populated database, check that both totals are positive.

## System architecture

#### From station files to annual summaries

```mermaid
flowchart TD
    A[Station files] --> B[Parse dates and scale readings]
    B --> C[Stage rows in PostgreSQL]
    C --> D[Daily observations]
    D --> E[Group by station and year]
    E --> F[Annual summaries]
    D --> G[Flask API]
    F --> G
    classDef storage fill:#0c5752,color:#fff,stroke:#44aa99
    class D,F storage
```

Each filename supplies the station ID. Each row contains a date in `YYYYMMDD` format followed by three measurements in tenths. The [loader](src/components/data_ingestion.py) converts `-9999` to SQL `NULL` before scaling.

#### Worked example

For a synthetic file named `DEMO.txt`, two daily observations produce one annual record.

| Date | Maximum °C | Minimum °C | Precipitation mm |
| --- | ---: | ---: | ---: |
| 2024-01-01 | 12 | 2 | 3 |
| 2024-01-02 | 16 | Missing | 1 |
| **2024 summary** | **14 mean** | **2 mean** | **4 total** |

Each temperature average uses only available readings. Missing precipitation contributes zero to the sum.

### Original project diagrams

![Original weather data file flow](images/WeatherDataFiles.png)

![Original weather pipeline building blocks](images/Workflow.png)

## Technology stack

### Tech stack flow

![Tech stack flow](docs/tech-stack-flow.svg)

## Data quality and reliability

Use `(station_id, date)` to identify a daily observation and station plus year to identify an annual summary. Check daily and aggregate totals through the API. The shared staging table limits execution to one batch job per database.

### What happens on reruns?

- The daily table keeps the first observation for each station and date through `ON CONFLICT DO NOTHING`.
- Existing station-year summaries are skipped. Late arrivals require a separate refresh of the affected summaries.
- Workers share a staging table. Run one batch job at a time per database.

## Getting started

### Run locally

Use Python 3.10 and a local PostgreSQL instance. The commands below assume a POSIX shell. The runtime dependencies use SQLAlchemy 1.4 for the existing SQL execution API and Werkzeug 2.x for Flask 2.1.

```bash
git clone https://github.com/ShubhamGupta19/Weather-Data-Ingestion-Pipeline.git
cd Weather-Data-Ingestion-Pipeline
python3.10 -m venv .venv
source .venv/bin/activate
python -m pip install 'SQLAlchemy>=1.4,<2' psycopg2-binary Flask==2.1.3 'Werkzeug>=2.1,<2.3' flask-swagger-ui==4.11.1
createdb -h localhost -p 5433 -U postgres weather_db
```

Match the connection settings in [database_config.py](src/config/database_config.py) to your local database. The example uses port `5433`. If PostgreSQL listens on `5432`, change the port in both places. Put station files in `wx_data/` and run from the repository root.

```bash
python main.py
python app.py
```

## Limitations and future enhancements

### Trade-offs

The pipeline favors replaying source files safely. Corrected readings and late arrivals need an explicit refresh because existing daily records and annual summaries are retained.

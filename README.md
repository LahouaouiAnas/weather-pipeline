# Weather Pipeline

A daily batch pipeline that collects hourly weather forecasts for several cities from the Open-Meteo API, stores them in PostgreSQL, checks their quality, and builds a daily summary per city. Orchestrated with Apache Airflow.

## Architecture

```
dim_city ──► extract ──► Open-Meteo API (one call per city)
                │
create_tables ──► load_raw ──► raw_weather
                │
          check_quality
                │
            transform ──► daily_weather
```

The pipeline follows an **ELT** pattern: raw hourly data is loaded first, then transformed with SQL inside PostgreSQL.

## Data model

| Table | Type | Grain |
|---|---|---|
| `dim_city` | Dimension | One row per city |
| `raw_weather` | Fact (raw) | One row per city per hour |
| `daily_weather` | Fact (summary) | One row per city per day |

## Tasks

| Task | What it does |
|---|---|
| `create_tables` | Creates the fact tables if they don't exist |
| `extract` | Reads cities from `dim_city` and calls the API for each |
| `load_raw` | Inserts the hourly rows into `raw_weather` |
| `check_quality` | Fails the run if a city is missing hours, has null values, or has temperatures outside -30 to 60 °C |
| `transform` | Computes daily min, max and average per city with SQL |

## Design decisions

- **ELT over ETL:** the forecast API doesn't serve past forecasts again, so the raw data is stored first. Transformations can be fixed or extended without calling the API again.
- **Idempotent loads:** every insert uses `ON CONFLICT ... DO UPDATE`, so re-running the pipeline never creates duplicates.
- **Quality gate:** `check_quality` runs before `transform`, so bad data never reaches the summary table. It has no retries, because bad data doesn't fix itself.
- **Dimension table for cities:** adding a city means inserting one row in `dim_city`, with no code change. Foreign keys prevent weather rows for unknown cities.
- **No credentials in code:** the database is accessed through an Airflow Connection (`weather_db`).

## Tech stack

Python, Apache Airflow 3.4, PostgreSQL, Open-Meteo API, WSL2 (Ubuntu).

## How to run

1. Install PostgreSQL and create the database:

   ```bash
   sudo -u postgres psql -c "CREATE USER airflow_user WITH PASSWORD 'YOUR_PASSWORD';"
   sudo -u postgres psql -c "CREATE DATABASE weather OWNER airflow_user;"
   ```

2. Create the city list:

   ```sql
   CREATE TABLE dim_city (
       city_id INTEGER PRIMARY KEY,
       name TEXT NOT NULL,
       country TEXT NOT NULL,
       latitude REAL NOT NULL,
       longitude REAL NOT NULL
   );

   INSERT INTO dim_city VALUES
       (1, 'Casablanca', 'Morocco', 33.57, -7.59),
       (2, 'Rabat', 'Morocco', 34.02, -6.84),
       (3, 'Marrakech', 'Morocco', 31.63, -8.01);
   ```

3. Install Airflow and the Postgres provider, then add the connection:

   ```bash
   airflow connections add weather_db \
       --conn-type postgres --conn-host localhost --conn-port 5432 \
       --conn-schema weather --conn-login airflow_user --conn-password YOUR_PASSWORD
   ```

4. Copy the DAG files into Airflow's `dags` folder, start Airflow, and trigger `weather_pipeline`.

## Next steps

- Run Airflow and PostgreSQL with Docker Compose
- Backfill historical data from Open-Meteo's historical API
- Add humidity and wind speed
- Look up city coordinates automatically with the Geocoding API

## Author

LAHOUAOUI ANAS · [LinkedIn] www.linkedin.com/in/anas-lahouaoui-63567a216


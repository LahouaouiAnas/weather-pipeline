from datetime import timedelta

import pendulum
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

URL = "https://api.open-meteo.com/v1/forecast"
CONN_ID = "weather_db"


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
)
def weather_pipeline():

    @task
    def create_tables():
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        hook.run(
            """
            CREATE TABLE IF NOT EXISTS raw_weather(
                city_id INTEGER NOT NULL REFERENCES dim_city(city_id),
                time TIMESTAMP NOT NULL,
                temperature REAL,
                PRIMARY KEY (city_id, time)
            );

            CREATE TABLE IF NOT EXISTS daily_weather(
                city_id INTEGER NOT NULL REFERENCES dim_city(city_id),
                day DATE NOT NULL,
                min_temp REAL,
                max_temp REAL,
                avg_temp REAL,
                PRIMARY KEY (city_id, day)    
            )
            """
        )

    @task
    def extract():
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        cities = hook.get_records(
            "SELECT city_id, latitude, longitude FROM dim_city ORDER BY city_id"
        )

        rows = []
        for city_id, latitude, longitude in cities:
            params = {
                "latitude": latitude,
                "longitude": longitude,
                "hourly": "temperature_2m",
                "timezone": "auto",
                "forecast_days": 1,
            }
            response = requests.get(URL, params=params, timeout=30)
            response.raise_for_status()
            hourly = response.json()["hourly"]

            for time, temperature in zip(hourly["time"], hourly["temperature_2m"]):
                rows.append([city_id, time, temperature])

        return rows



    
    @task
    def load_raw(rows):
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        conn = hook.get_conn()
        with conn, conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO raw_weather (city_id, time, temperature)
                VALUES (%s, %s, %s)
                ON CONFLICT (city_id, time) DO UPDATE SET
                    temperature = EXCLUDED.temperature
                """,
                rows,
            )
            
    @task
    def transform():
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        hook.run(
            """
            INSERT INTO daily_weather (city_id, day, min_temp, max_temp, avg_temp)
            SELECT
                city_id,
                time::date  AS day,
                MIN(temperature) AS min_temp,
                MAX(temperature) AS max_temp,
                AVG(temperature) AS avg_temp
            FROM raw_weather
            GROUP BY city_id, day
            ON CONFLICT (city_id, day) DO UPDATE SET
                min_temp = EXCLUDED.min_temp,
                max_temp = EXCLUDED.max_temp,
                avg_temp = EXCLUDED.avg_temp 
            """
        )

    @task(retries=0)
    def check_data_quality():
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        results = hook.get_records(
            """
                SELECT
                c.name,
                COUNT(r.time) AS raw_count,
                COUNT(*) FILTER (WHERE r.time IS NULL OR r.temperature IS NULL) AS null_count,
                COUNT(*) FILTER (WHERE r.temperature < -30 OR r.temperature > 50) AS out_of_range_temp
                FROM dim_city c
                JOIN raw_weather r ON c.city_id = r.city_id
                AND r.time::date = (SELECT MAX(time::date) FROM raw_weather)
                GROUP BY c.name
                ORDER BY c.name
            """
        )

        problems = []
        for name, raw_count, null_count, out_of_range_temp in results:
            if raw_count != 24:
                problems.append(f"{name}: expected 24 rows, got {raw_count}")
            if null_count > 0:
                problems.append(f"{name}: {null_count} rows have NULL temperature values")
            if out_of_range_temp > 0:
                problems.append(f"{name}: {out_of_range_temp} rows have abnormal temperature values")

        if problems:
            raise ValueError("Data quality check failed:\n" + "\n".join(problems))

        print(f"Data quality check passed for {len(results)} cities")


    tables = create_tables()
    raw = load_raw(extract())
    tables >> raw >> check_data_quality() >> transform()


weather_pipeline()
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import psycopg2


def get_connection():
    return psycopg2.connect(
        host="localhost",
        port=5433,
        database="learning",
        user="postgres",
        password=os.getenv("POSTGRES_PASSWORD")
    )


def run_sql(sql):
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(sql)
    conn.commit()
    cur.close()
    conn.close()


def fetch_one(sql):
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(sql)
    row = cur.fetchone()
    cur.close()
    conn.close()
    return row


def validate_data():
    """Stop the pipeline before any table is rebuilt if the raw data is empty or broken."""
    total, missing_titles = fetch_one("""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE title IS NULL)
        FROM netflix_data;
    """)
    if total == 0:
        raise ValueError("netflix_data is empty, so the pipeline stopped before rebuilding any table.")
    if missing_titles == total:
        raise ValueError("Every row in netflix_data is missing a title, so the pipeline stopped.")
    print(f"Validation passed: {total} rows, {missing_titles} without a title will be dropped.")


def create_clean_table():
    run_sql("""
        DROP TABLE IF EXISTS netflix_clean;

        CREATE TABLE netflix_clean AS
        SELECT *
        FROM netflix_data
        WHERE title IS NOT NULL;
    """)


def create_year_summary():
    run_sql("""
        DROP TABLE IF EXISTS netflix_yearly_summary;

        CREATE TABLE netflix_yearly_summary AS
        SELECT
            release_year,
            COUNT(*) AS total_titles
        FROM netflix_clean
        GROUP BY release_year;
    """)


def create_country_summary():
    run_sql("""
        DROP TABLE IF EXISTS netflix_country_summary;

        CREATE TABLE netflix_country_summary AS
        SELECT
            country,
            COUNT(*) AS total_titles
        FROM netflix_clean
        WHERE country IS NOT NULL
        GROUP BY country;
    """)


with DAG(
    dag_id="netflix_etl",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False
) as dag:

    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data
    )

    clean = PythonOperator(
        task_id="create_clean_table",
        python_callable=create_clean_table
    )

    year_summary = PythonOperator(
        task_id="create_year_summary",
        python_callable=create_year_summary
    )

    country_summary = PythonOperator(
        task_id="create_country_summary",
        python_callable=create_country_summary
    )

    validate >> clean >> year_summary >> country_summary

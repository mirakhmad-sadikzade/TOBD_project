from __future__ import annotations

import os
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine

DATA_DIR = "/opt/shared/data"
RAW_PATH = os.path.join(DATA_DIR, "raw", "transactions.csv")
PROCESSED_PATH = os.path.join(DATA_DIR, "processed", "customer_metrics.csv")
ENGINE_URL = "postgresql+psycopg2://postgres:postgres@postgres:5432/dwh"


def ensure_dirs() -> None:
    os.makedirs(os.path.dirname(RAW_PATH), exist_ok=True)
    os.makedirs(os.path.dirname(PROCESSED_PATH), exist_ok=True)


def generate_synthetic_transactions(**_context) -> None:
    ensure_dirs()

    np.random.seed(42)
    users = [f"user_{i:04d}" for i in range(1, 501)]
    categories = ["electronics", "fashion", "grocery", "sports", "home", "beauty"]
    cities = ["Moscow", "Saint Petersburg", "Kazan", "Novosibirsk", "Ekaterinburg"]
    channels = ["web", "mobile", "offline"]

    rows = 5000
    now = datetime.utcnow()
    dates = [now - timedelta(days=np.random.randint(0, 60)) for _ in range(rows)]

    df = pd.DataFrame(
        {
            "user_id": np.random.choice(users, rows),
            "session_id": np.random.randint(1_000_000, 9_999_999, rows),
            "event_time": dates,
            "category": np.random.choice(categories, rows, p=[0.2, 0.2, 0.25, 0.15, 0.1, 0.1]),
            "product_id": np.random.randint(10_000, 99_999, rows),
            "price": np.round(np.random.exponential(70, rows) + 5, 2),
            "quantity": np.random.randint(1, 4, rows),
            "channel": np.random.choice(channels, rows, p=[0.5, 0.4, 0.1]),
            "city": np.random.choice(cities, rows),
        }
    )
    df["total_value"] = df["price"] * df["quantity"]

    df.to_csv(RAW_PATH, index=False)
    print(f"Wrote synthetic dataset to {RAW_PATH}")


def load_metrics_to_postgres(**_context) -> None:
    if not os.path.exists(PROCESSED_PATH):
        raise FileNotFoundError(f"Processed file not found at {PROCESSED_PATH}")

    df = pd.read_csv(PROCESSED_PATH, parse_dates=["last_purchase"])

    # Создаем engine для подключения к PostgreSQL
    engine = create_engine(ENGINE_URL)
    
    # Загружаем данные в таблицу
    df.to_sql(
        "customer_metrics",
        engine,
        if_exists="replace",
        index=False,
        method="multi",
        chunksize=1000,
    )
    
    engine.dispose()

    print(f"Loaded {len(df)} aggregated rows into Postgres table customer_metrics")


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="customer_behavior",
    default_args=default_args,
    description="ETL: generate synthetic ecommerce data, process in Spark, load to Postgres",
    schedule_interval=None,
    start_date=datetime(2024, 12, 1),
    catchup=False,
    tags=["bigdata", "spark", "customer"],
) as dag:
    generate_data = PythonOperator(
        task_id="generate_synthetic_data",
        python_callable=generate_synthetic_transactions,
    )

    spark_process = BashOperator(
        task_id="spark_transform",
        bash_command="python /opt/shared/spark_jobs/customer_behavior_job.py",
        env={"SPARK_MASTER": "local[*]"},
    )

    load_to_db = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_metrics_to_postgres,
    )

    generate_data >> spark_process >> load_to_db


#!/usr/bin/env python3
"""
Spark job для агрегации метрик покупательского поведения.
Читает transactions.csv, вычисляет метрики по клиентам и сохраняет в customer_metrics.csv.
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, avg, count, max as spark_max, row_number
)
from pyspark.sql.types import TimestampType

# Пути к данным
DATA_DIR = os.getenv("DATA_DIR", "/opt/shared/data")
RAW_PATH = os.path.join(DATA_DIR, "raw", "transactions.csv")
PROCESSED_DIR = os.path.join(DATA_DIR, "processed", "customer_metrics")
PROCESSED_FILE = os.path.join(DATA_DIR, "processed", "customer_metrics.csv")

# Мастер Spark - используем локальный режим для избежания проблем с подключением к кластеру
# Можно переключить на "spark://spark:7077" если кластер настроен правильно
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")

print(f"Using SPARK_MASTER={SPARK_MASTER}")
print(f"Reading from {RAW_PATH}")
print(f"Using PROCESSED_DIR={PROCESSED_DIR}")
print(f"Using PROCESSED_FILE={PROCESSED_FILE}")

# Создаем SparkSession
spark = SparkSession.builder \
    .appName("CustomerBehaviorAggregation") \
    .master(SPARK_MASTER) \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

try:
    # Читаем сырые транзакции
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(RAW_PATH)
    
    # Преобразуем event_time в timestamp если нужно
    if df.schema["event_time"].dataType != TimestampType():
        from pyspark.sql.functions import to_timestamp
        df = df.withColumn("event_time", to_timestamp(col("event_time")))
    
    # Вычисляем total_value если его нет
    if "total_value" not in df.columns:
        df = df.withColumn("total_value", col("price") * col("quantity"))
    
    # Агрегируем базовые метрики по клиентам
    metrics = df.groupBy("user_id").agg(
        spark_sum("total_value").alias("total_spent"),
        avg("total_value").alias("avg_ticket"),
        count("session_id").alias("purchase_count"),
        spark_sum("quantity").alias("items_count"),
        spark_max("event_time").alias("last_purchase")
    )
    
    # Вычисляем топ категорию для каждого пользователя
    from pyspark.sql.window import Window
    category_counts = df.groupBy("user_id", "category") \
        .agg(count("*").alias("cat_freq"))
    
    window_spec = Window.partitionBy("user_id").orderBy(col("cat_freq").desc())
    top_categories = category_counts \
        .withColumn("rn", row_number().over(window_spec)) \
        .filter(col("rn") == 1) \
        .select("user_id", col("category").alias("top_category"))
    
    # Объединяем метрики с топ категориями
    from pyspark.sql.functions import round
    final_metrics = metrics.join(top_categories, on="user_id", how="left") \
        .select(
            "user_id",
            round(col("total_spent"), 2).alias("total_spent"),
            round(col("avg_ticket"), 2).alias("avg_ticket"),
            "purchase_count",
            "items_count",
            "last_purchase",
            col("top_category")
        )
    
    # Создаем директорию если нужно
    os.makedirs(os.path.dirname(PROCESSED_FILE), exist_ok=True)
    
    # Сохраняем в CSV (coalesce(1) для одного файла)
    final_metrics.coalesce(1).write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(PROCESSED_DIR)
    
    # Копируем файл из директории в нужное место
    import glob
    import shutil
    csv_files = glob.glob(os.path.join(PROCESSED_DIR, "part-*.csv"))
    if csv_files:
        shutil.copy(csv_files[0], PROCESSED_FILE)
        print(f"Wrote aggregated metrics to {PROCESSED_FILE}")
    else:
        # Fallback: используем pandas если доступен
        try:
            pandas_df = final_metrics.toPandas()
            pandas_df.to_csv(PROCESSED_FILE, index=False)
            print(f"Wrote aggregated metrics to {PROCESSED_FILE} (via pandas)")
        except Exception as e:
            print(f"Warning: Could not write single CSV file: {e}", file=sys.stderr)
            print(f"Data saved to {PROCESSED_DIR}")
    
    print(f"Processed {final_metrics.count()} customer records")
    
except Exception as e:
    print(f"Error processing data: {e}", file=sys.stderr)
    import traceback
    traceback.print_exc()
    sys.exit(1)
finally:
    spark.stop()


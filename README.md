# Big Data Project – Анализ покупательского поведения (Тема 6)

Прототип распределённого стенда для анализа покупательского поведения. Используются Docker, Airflow (оркестрация), Spark (обработка), PostgreSQL (хранилище) и Streamlit (дашборд). Данные генерируются синтетически и проходят полный цикл ETL.

## Архитектура

- Airflow: генерирует сырые данные, запускает Spark-трансформацию и загружает результат в PostgreSQL.
- Spark (master + worker): агрегирует события покупок и считает метрики по клиентам.
- PostgreSQL: хранит витрину `customer_metrics`.
- Streamlit: визуализирует метрики и топ-клиентов.
- Общие volume `./data` используется для обмена файлами между Airflow и Spark.

### Поток данных

Источник (генератор) → Airflow DAG → Spark job → CSV с витриной → загрузка в PostgreSQL → Streamlit дашборд.

## Быстрый старт

Предусловия: Docker / Docker Compose установлены.

```bash
docker compose up --build
```

Сервисы:
- Airflow UI: http://localhost:8080 (логин/пароль: `admin` / `admin`)
- Streamlit: http://localhost:8501
- Spark UI: http://localhost:8081
- PostgreSQL: localhost:5432 (user/pass `postgres`/`postgres`, БД `dwh`)

## Запуск пайплайна
1) Откройте Airflow UI и запустите DAG `customer_behavior`.
2) Таски DAG:
   - `generate_synthetic_data`: создаёт `data/raw/transactions.csv` (≈5000 событий).
   - `spark_transform`: Spark читает сырые данные, считает метрики и сохраняет `data/processed/customer_metrics.csv`.
   - `load_to_postgres`: загружает витрину в таблицу `customer_metrics` БД `dwh`.
3) Откройте Streamlit дашборд, чтобы увидеть результаты.

## Структура проекта

```
.
├─ dags/                      # Airflow DAG
├─ data/raw, data/processed   # Сырые и обработанные данные (shared volume)
├─ init/postgres/init.sql     # Создание БД airflow и dwh
├─ spark_jobs/                # PySpark job
├─ streamlit_app/             # Дашборд
├─ requirements/              # Требования для образов
├─ Dockerfile.airflow
├─ Dockerfile.streamlit
└─ docker-compose.yml
```

## Что внутри
- `dags/customer_behavior_dag.py`: PythonOperator для генерации данных, BashOperator для запуска PySpark скрипта, загрузка витрины в Postgres.
- `spark_jobs/customer_behavior_job.py`: SparkSession master `spark://spark:7077`, агрегации LTV/средний чек/категория.
- `streamlit_app/app.py`: фильтры по датам, топ-10 клиентов, распределение категорий, таблица витрины.

## Подмена датасета
Поместите свой файл в `data/raw/transactions.csv` с колонками: `user_id, session_id, event_time, category, product_id, price, quantity, channel, city`. Перезапустите DAG.

## Полезные команды
- Остановить: `docker compose down`
- Очистить volume Postgres: `docker compose down -v`
- Пересобрать: `docker compose build`

## Возможные доработки
- Добавить Kafka/MinIO как источник/хранилище сырых данных.
- Расширить витрину (RFM, когорты) и автоматизировать расписание DAG.
- Подключить мониторинг (Prometheus/Grafana) и алерты Airflow.


CREATE DATABASE airflow;
CREATE DATABASE dwh;

CREATE USER airflow WITH PASSWORD 'airflow';
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;
GRANT ALL PRIVILEGES ON DATABASE dwh TO postgres;

\c airflow;
GRANT ALL ON SCHEMA public TO airflow;

\c dwh;
GRANT ALL ON SCHEMA public TO postgres;


#!/bin/bash
# Скрипт для создания пользователя Airflow с фиксированным паролем

airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin


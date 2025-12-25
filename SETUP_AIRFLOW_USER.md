# Настройка пользователя Airflow

## Способ 1: Найти пароль в логах

В терминале, где запущен `docker compose up`, найдите строки:
```
standalone | Login with username: admin  password: <ПАРОЛЬ>
```

## Способ 2: Создать пользователя вручную

Выполните команду:

```bash
docker exec -it bd6-airflow airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin
```

Если пользователь уже существует, используйте команду для обновления пароля:

```bash
docker exec -it bd6-airflow airflow users update \
    --username admin \
    --password admin
```

## Способ 3: Проверить файл с паролем

Airflow может сохранить пароль в файл. Проверьте:

```bash
docker exec -it bd6-airflow cat /standalone_admin_password.txt 2>/dev/null || echo "Файл не найден"
```


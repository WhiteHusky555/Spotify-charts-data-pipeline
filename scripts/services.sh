#!/usr/bin/env bash
# Готовит настройки подключения Airflow к PostgreSQL и запускает выбранную службу.
# Docker вызывает этот скрипт внутри контейнеров при старте и проверке базы.

set -euo pipefail

: "${LAB_PASSWORD:?Задайте LAB_PASSWORD перед запуском Docker Compose}"

# Для доступа к уже созданной базе нужен тот же пароль стенда, что и при первом запуске.
db_password=$(printf 'postgres:%s' "$LAB_PASSWORD" | sha256sum | cut -d ' ' -f1)

case "${1:-}" in
    postgres)
        # Запускает базу, где Airflow хранит пользователей, подключения и историю задач.
        export POSTGRES_PASSWORD="$db_password"
        unset LAB_PASSWORD
        exec docker-entrypoint.sh postgres
        ;;
    check-postgres)
        # Проверяет, принимает ли база подключение с учётными данными Airflow.
        export PGPASSWORD="$db_password"
        exec psql -w -X -h postgres -U spotify -d spotify -c '\conninfo'
        ;;
    airflow)
        # Настраивает доступ к базе и защиту сохранённых подключений Airflow.
        shift
        export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://spotify:$db_password@postgres/spotify"
        web_key=$(printf 'web:%s' "$LAB_PASSWORD" | sha256sum | cut -d ' ' -f1)
        fernet_key=$(printf 'fernet:%s' "$LAB_PASSWORD" | openssl dgst -sha256 -binary | openssl base64 -A | tr '+/' '-_')
        export AIRFLOW__WEBSERVER__SECRET_KEY="$web_key" AIRFLOW__CORE__FERNET_KEY="$fernet_key"
        # Пароль администратора нужен только в процессе первичной настройки.
        if [[ ${1:-} != bash ]]; then unset LAB_PASSWORD; fi
        exec /entrypoint "$@"
        ;;
    *) echo 'Неизвестный сервис' >&2; exit 1 ;;
esac

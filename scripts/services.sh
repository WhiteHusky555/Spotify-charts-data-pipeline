#!/usr/bin/env bash
# Готовит настройки подключения Airflow к PostgreSQL и запускает выбранную службу.
# Docker вызывает этот скрипт внутри контейнеров при старте и проверке базы.

set -euo pipefail

# Имена CLICKHOUSE_* нужны только образу ClickHouse.
unset CLICKHOUSE_USER CLICKHOUSE_PASSWORD
: "${LAB_USER:?Проверьте admin.env}" "${LAB_PASSWORD:?Проверьте admin.env}"

case "${1:-}" in
    postgres)
        # Запускает базу, где Airflow хранит пользователей, подключения и историю задач.
        export POSTGRES_USER="$LAB_USER" POSTGRES_PASSWORD="$LAB_PASSWORD"
        unset LAB_PASSWORD
        exec docker-entrypoint.sh postgres
        ;;
    check-postgres)
        # Проверяет, принимает ли база подключение с учётными данными Airflow.
        export PGPASSWORD="$LAB_PASSWORD"
        exec psql -w -X -h postgres -U "$LAB_USER" -d "$POSTGRES_DB" -c '\conninfo'
        ;;
    airflow)
        # Настраивает доступ к базе и защиту сохранённых подключений Airflow.
        shift
        # Спецсимволы в пароле не должны менять структуру URL подключения.
        db_password=$(python -c 'import os, urllib.parse; print(urllib.parse.quote(os.environ["LAB_PASSWORD"], safe=""))')
        export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://$LAB_USER:$db_password@postgres/spotify"
        web_key=$(printf 'web:%s' "$LAB_PASSWORD" | sha256sum | cut -d ' ' -f1)
        fernet_key=$(printf 'fernet:%s' "$LAB_PASSWORD" | openssl dgst -sha256 -binary | openssl base64 -A | tr '+/' '-_')
        export AIRFLOW__WEBSERVER__SECRET_KEY="$web_key" AIRFLOW__CORE__FERNET_KEY="$fernet_key"
        # Пароль администратора нужен только в процессе первичной настройки.
        if [[ ${1:-} != bash ]]; then unset LAB_PASSWORD; fi
        exec /entrypoint "$@"
        ;;
    *) echo 'Неизвестный сервис' >&2; exit 1 ;;
esac

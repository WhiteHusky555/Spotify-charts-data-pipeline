#!/usr/bin/env bash
set -euo pipefail

# Этот файл выполняется внутри Linux-контейнеров PostgreSQL и Airflow.
: "${LAB_PASSWORD:?Задайте LAB_PASSWORD перед запуском Docker Compose}"

# Сохраняем совместимость с паролями и ключами ранее созданных томов.
db_password=$(printf 'postgres:%s' "$LAB_PASSWORD" | sha256sum | cut -d ' ' -f1)

case "${1:-}" in
    postgres)
        export POSTGRES_PASSWORD="$db_password"
        unset LAB_PASSWORD
        exec docker-entrypoint.sh postgres
        ;;
    check-postgres)
        # На localhost PostgreSQL может доверять клиенту. Проверяем пароль по сети.
        export PGPASSWORD="$db_password"
        exec psql -w -X -h postgres -U spotify -d spotify -c '\conninfo'
        ;;
    airflow)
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

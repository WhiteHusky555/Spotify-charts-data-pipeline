#!/usr/bin/env bash
# lab подключает этот файл через source, чтобы все сервисы получили одно окружение.

prepare_credentials() {
    if [[ -z ${LAB_PASSWORD:-} ]]; then
        read -rsp 'Пароль стенда Spotify: ' LAB_PASSWORD || fail 'Задай LAB_PASSWORD в окружении.'
        echo
    fi
    [[ -n $LAB_PASSWORD ]] || fail 'Пароль не может быть пустым.'
    export LAB_PASSWORD
    # Разные префиксы дают отдельные ключи. Fernet ожидает 32 байта в URL-safe Base64.
    LAB_DB_PASSWORD=$(printf 'postgres:%s' "$LAB_PASSWORD" | sha256sum | cut -d ' ' -f1)
    LAB_WEB_KEY=$(printf 'web:%s' "$LAB_PASSWORD" | sha256sum | cut -d ' ' -f1)
    LAB_FERNET_KEY=$(printf 'fernet:%s' "$LAB_PASSWORD" | openssl dgst -sha256 -binary | openssl base64 -A | tr '+/' '-_')
    export LAB_DB_PASSWORD LAB_WEB_KEY LAB_FERNET_KEY
}

wait_for() {
    local service=$1 attempt
    shift
    for ((attempt=0; attempt<50; attempt++)); do
        if "$@" >/dev/null 2>&1; then return; fi
        sleep 2
    done
    fail "Сервис $service не готов. Проверь docker compose logs --tail 40 $service"
}

start_postgres() {
    # Существующий контейнер запускаем с прежней конфигурацией до проверки пароля.
    if [[ -n $(compose ps -aq postgres) ]]; then
        compose start postgres
    else
        compose up -d postgres
    fi
    wait_for postgres compose exec -T postgres pg_isready -U spotify -d spotify
    # На localhost PostgreSQL может доверять клиенту. Проверяем пароль по сети Docker.
    PGPASSWORD="$LAB_DB_PASSWORD" compose exec -T -e PGPASSWORD postgres \
        psql -w -X -h postgres -U spotify -d spotify -c '\conninfo' >/dev/null 2>&1 ||
        fail 'Нет доступа к PostgreSQL. Используй пароль первого запуска.'
}

start_data_services() {
    compose up -d --wait --wait-timeout 120 postgres clickhouse kafka
    # Автосоздание топиков выключено. При повторном запуске сохраняем смещения.
    compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
        --create --if-not-exists --topic spotify_stream --partitions 3 --replication-factor 1
}

# HTTP 200 возможен и при остановленном triggerer, поэтому читаем статусы из JSON.
airflow_ready() {
    compose exec -T webserver python -c '
import json, urllib.request
with urllib.request.urlopen("http://127.0.0.1:8080/health", timeout=4) as response:
    status = json.load(response)
raise SystemExit(any(status[name]["status"] != "healthy" for name in ("metadatabase", "scheduler", "triggerer")))'
}

start_airflow() {
    # Создаём папку от имени пользователя до монтирования в Docker.
    mkdir -p dags
    # Все три процесса Airflow используют образ, описанный у scheduler.
    compose build --quiet scheduler
    echo 'Настраиваю Airflow и проверяю подключения'
    compose run --rm --no-deps -T -e LAB_PASSWORD -e AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR scheduler bash -ec \
        'airflow db migrate && python /opt/airflow/init.py'
    compose up -d --no-build scheduler triggerer webserver
    wait_for webserver airflow_ready
}

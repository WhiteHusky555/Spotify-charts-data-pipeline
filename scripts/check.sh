#!/usr/bin/env bash
# Проверяет перед запуском, доступен ли Docker с Linux-контейнерами и подходит ли конфигурация Compose.
# Если другой сервис занял порт Airflow или ClickHouse, сообщает номер порта и останавливает запуск.

set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
source scripts/common.sh

check_port() {
    local service=$1 port=$2
    # При повторном запуске наш контейнер уже может занимать свой порт.
    if [[ -z $(compose ps -q --status running "$service") ]] &&
       (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
        fail "Порт $port для $service уже занят."
    fi
}

require_tools docker
os_type=$(docker info --format '{{.OSType}}') || fail 'Docker Engine недоступен.'
[[ $os_type == linux ]] || fail 'Переключите Docker на Linux containers.'
docker compose version >/dev/null || fail 'Нужен Docker Compose v2.'
compose config --quiet
check_port clickhouse 8123
check_port webserver 8080
echo 'Зависимости, Docker Compose и порты проверены'

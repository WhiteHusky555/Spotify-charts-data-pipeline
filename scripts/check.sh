#!/usr/bin/env bash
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

require_tools docker curl openssl sha256sum mktemp
docker info >/dev/null || fail 'Docker Engine недоступен.'
docker compose version >/dev/null || fail 'Нужен Docker Compose v2.'
# Проверяем конфигурацию без вывода переменных окружения.
compose config --quiet
check_port clickhouse 28123
check_port webserver 28080
echo 'Зависимости, Docker Compose и порты проверены'

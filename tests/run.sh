#!/usr/bin/env bash
# Запускает тесты в отдельном проекте Docker. Рабочие данные и порты стенда не используются.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

project="spotify-test-$(openssl rand -hex 8)"
LAB_PASSWORD=$(openssl rand -hex 24)
export LAB_PASSWORD

compose() {
    docker compose -p "$project" -f compose.yaml -f tests/compose.yaml "$@"
}

# Удаляем только временные ресурсы этого запуска, в том числе при провале тестов.
trap 'compose --profile tools down --volumes --remove-orphans' EXIT

compose --profile tools config --quiet
compose run --rm --no-deps -T generator tests/unit

# Проверяем запуск полного стенда, включая миграции, подключения и импорт DAG.
compose up -d --no-build --wait --wait-timeout 240
# Повторное развёртывание должно проходить на уже созданной схеме.
compose run --rm --no-deps -T ddl
compose run --rm --no-deps -T generator tests/integration

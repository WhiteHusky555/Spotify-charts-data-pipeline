#!/usr/bin/env bash
# Явное имя проекта защищает соседние стенды от случайной остановки.
compose() {
    docker compose -p spotify-lab8 -f compose.yaml "$@"
}

fail() {
    printf 'Ошибка: %s\n' "$*" >&2
    exit 1
}

require_tools() {
    local tool
    for tool in "$@"; do
        command -v "$tool" >/dev/null || fail "Установи $tool."
    done
}

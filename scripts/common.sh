#!/usr/bin/env bash
# Общие команды для Bash-скриптов ЛР8. Скрипты подключают этот файл сами.

# Направляет команды Docker Compose только стенду Spotify.
compose() {
    docker compose -p spotify-lab8 -f compose.yaml "$@"
}

# Показывает причину ошибки и завершает текущий скрипт.
fail() {
    printf 'Ошибка: %s\n' "$*" >&2
    exit 1
}

# Сообщает, какой программы не хватает для выполнения команды.
require_tools() {
    local tool
    for tool in "$@"; do
        command -v "$tool" >/dev/null || fail "Установи $tool."
    done
}

#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
source scripts/common.sh

[[ $# == 0 || ( $# == 1 && ( $1 == --print || $1 == --apply ) ) ]] || fail 'Использование: bash ./lab ddl [--print]'

# Порядок задают двухзначные префиксы. Проверочные запросы лежат вне ddl/.
export LC_ALL=C
shopt -s nullglob
files=(sql/ddl/[0-9][0-9]-*.sql)
(( ${#files[@]} )) || fail 'В sql/ddl нет пронумерованных SQL-файлов.'

for file in "${files[@]}"; do
    if [[ ${1:-} == --print ]]; then
        printf '%s\n' "-- $file"
        cat "$file"
        printf '\n'
    else
        echo "DDL: $file"
        # При запуске через Compose клиент работает в отдельном контейнере.
        if [[ ${1:-} == --apply ]]; then
            clickhouse-client --host clickhouse --user spotify --multiquery < "$file"
        else
            compose exec -T clickhouse clickhouse-client --user spotify --multiquery < "$file"
        fi
    fi
done

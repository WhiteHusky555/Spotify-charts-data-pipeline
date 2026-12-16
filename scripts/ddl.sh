#!/usr/bin/env bash
# Создаёт базы, таблицы и представления ClickHouse из файлов sql/ddl по порядку номеров.
# С ключом --print выводит общий SQL для DBeaver без изменений в базе.

set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
source scripts/common.sh

[[ $# == 0 || ( $# == 1 && ( $1 == --print || $1 == --apply ) ) ]] || fail 'Использование: bash ./lab ddl [--print]'

export LC_ALL=C
shopt -s nullglob
files=(sql/ddl/[0-9][0-9]-*.sql)
(( ${#files[@]} )) || fail 'В sql/ddl нет пронумерованных SQL-файлов.'

# При ошибке выполнение остановится на файле, имя которого выведено последним.
for file in "${files[@]}"; do
    if [[ ${1:-} == --print ]]; then
        printf '%s\n' "-- $file"
        cat "$file"
        printf '\n'
    else
        echo "DDL: $file"
        if [[ ${1:-} == --apply ]]; then
            clickhouse-client --host clickhouse --user "$CLICKHOUSE_USER" --multiquery < "$file"
        else
            compose exec -T clickhouse bash -c 'exec clickhouse-client --user "$CLICKHOUSE_USER" --multiquery' < "$file"
        fi
    fi
done

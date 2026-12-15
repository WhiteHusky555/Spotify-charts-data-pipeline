#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
source scripts/common.sh

# Версию и SHA-256 обновляем вместе, чтобы воспроизводить один и тот же набор.
csv=data/Top_spotify_songs.csv
revision=e37025a2ee5efaa9eefd2376a61b395afd798d15
checksum=afac5ff321864cb7d20f55a56dffc32b0c1223e3eff30aa819c9a2b4950ee19c
url="https://huggingface.co/datasets/VictorHu0602/spotifymusic_73countries/resolve/$revision/${csv##*/}"

verify_csv() {
    printf '%s  %s\n' "$checksum" "$1" | sha256sum --check --status
}

require_tools sha256sum
if [[ -f $csv ]]; then
    # Не перезаписываем файл, в котором могут быть локальные правки.
    verify_csv "$csv" ||
        fail "Файл $csv отличается от исходного CSV. Сохрани его отдельно и повтори запуск."
else
    require_tools curl mktemp
    mkdir -p data
    # Временный файл лежит рядом с CSV. Генератор увидит его только после проверки.
    tmp=$(mktemp "$csv.part.XXXXXXXX")
    trap 'rm -f -- "$tmp"' EXIT
    echo 'Скачиваю исходный CSV (408 МБ)'
    curl -fsSL --retry 3 --connect-timeout 20 --max-time 900 "$url" -o "$tmp"
    verify_csv "$tmp" || fail 'Контрольная сумма загруженного CSV не совпала.'
    chmod 644 "$tmp"
    mv -- "$tmp" "$csv"
    trap - EXIT
fi
echo 'CSV проверен'

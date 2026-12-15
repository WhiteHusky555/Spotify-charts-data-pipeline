#!/usr/bin/env bash
# Скачивает CSV с чартами Spotify с Hugging Face в каталог data.
# Если файл уже есть, проверяет его и сохраняет локальную копию без перезаписи.

set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
source scripts/common.sh

csv=data/Top_spotify_songs.csv
revision=e37025a2ee5efaa9eefd2376a61b395afd798d15
checksum=$(cat scripts/dataset.sha256)
url="https://huggingface.co/datasets/VictorHu0602/spotifymusic_73countries/resolve/$revision/${csv##*/}"

# Проверяет, совпадает ли файл с версией датасета, выбранной для ЛР8.
verify_csv() {
    printf '%s  %s\n' "$checksum" "$1" | sha256sum --check --status
}

require_tools sha256sum
if [[ -f $csv ]]; then
    verify_csv "$csv" ||
        fail "Файл $csv отличается от исходного CSV. Сохрани его отдельно и повтори запуск."
else
    require_tools curl mktemp
    mkdir -p data
    # Генератор получит доступ к файлу только после успешной проверки загрузки.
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

"""Сообщает Docker, готов ли Airflow к работе.

Проверяет базу метаданных, планировщик и службу ожидания событий.
Если какой-либо компонент сообщает о сбое, проверка завершается с ошибкой.
"""

import json
from urllib.request import urlopen


with urlopen("http://127.0.0.1:8080/health", timeout=4) as response:
    health = json.load(response)

for component in ("metadatabase", "scheduler", "triggerer"):
    if health[component]["status"] != "healthy":
        raise SystemExit(f"{component} is not healthy")

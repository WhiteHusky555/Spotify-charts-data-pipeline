"""Check all Airflow components, since /health can return 200 on partial failure."""

import json
from urllib.request import urlopen


with urlopen("http://127.0.0.1:8080/health", timeout=4) as response:
    health = json.load(response)

for component in ("metadatabase", "scheduler", "triggerer"):
    if health[component]["status"] != "healthy":
        raise SystemExit(f"{component} is not healthy")

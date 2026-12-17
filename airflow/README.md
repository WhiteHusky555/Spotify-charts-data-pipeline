# Запуск и диагностика Airflow

[Быстрый старт](../README.md#start) · [Подключения](../README.md#access) · [Задачи и XCom](../dags/README.md)

Выполняйте команды из корня проекта. Для обычного запуска отдельных команд Airflow не требуется.

```bash
bash ./lab up
```

## Что запускает Docker

[Dockerfile](Dockerfile) собирает общий образ Airflow и генератора с [провайдерами Kafka и ClickHouse](requirements.txt). [Конфигурация Compose](../compose.airflow.yaml) подключает каталоги [DAG](../dags/) и [запросов ETL](../sql/etl/) в режиме чтения.

Контейнер `airflow-init` применяет миграции к базе метаданных PostgreSQL, затем запускает [init.py](init.py). Скрипт проверяет импорт двух DAG, создаёт администратора при первом запуске и обновляет подключения. В **Admin → Connections** должны появиться две записи.

| Connection ID | Что проверяет инициализация |
|---|---|
| `spotify_clickhouse` | ClickHouse отвечает на `clickhouse:8123` внутри Docker |
| `kafka_default` | Брокер `kafka:9092` видит топик `spotify_stream` с тремя партициями |

Статус `Exited (0)` у `airflow-init` означает, что подготовка завершилась успешно. Затем работают `scheduler` с LocalExecutor, `triggerer` для отложенных задач и `webserver` для интерфейса и API.

## Где искать причину сбоя

Посмотреть состояние контейнеров.

```bash
bash ./lab status
```

Если запуск остановился на этапе подготовки, проверьте журналы одноразовых контейнеров.

```bash
docker compose logs --tail 50 download kafka-init ddl airflow-init
```

Если PostgreSQL не принимает подключения, проверьте его журнал.

```bash
docker compose logs --tail 50 postgres
```

Если [интерфейс](http://127.0.0.1:8080) не открывается или задачи долго ждут, проверьте службы Airflow.

```bash
docker compose logs --tail 50 webserver scheduler triggerer
```

После запуска веб-сервера можно повторить встроенную проверку [health.py](health.py).

```bash
docker compose exec -T webserver python /opt/airflow/health.py
```

При успехе скрипт завершается без вывода. На странице [Airflow health](http://127.0.0.1:8080/health) проверьте статус `healthy` у `metadatabase`, `scheduler` и `triggerer`. Для проверки самого ClickHouse откройте [ping](http://127.0.0.1:8123/ping). Ожидается ответ `Ok.`

Проверить ошибки импорта DAG на работающем планировщике.

```bash
docker compose exec -T scheduler airflow dags list-import-errors
```

<a id="volumes"></a>

## Если остались тома от старой версии

Если PostgreSQL инициализирован с пользователем `spotify`, обновление файлов не переименует его. Чтобы проверить запуск на отдельных томах, сначала освободите порты 8080 и 8123. Остановить основной стенд можно из корня репозитория.

```bash
bash ./lab down
```

Следующая команда создаст второй проект `spotify-demo` со своими томами. Папка `data/` с исходным CSV останется общей.

```bash
docker compose -p spotify-demo up --build -d --wait
```

Для этого проекта указывайте `-p spotify-demo` в каждой команде Compose. Скрипт `lab` управляет только основным проектом `spotify-lab8`.

```bash
docker compose -p spotify-demo ps -a
```

Остановить второй проект с сохранением томов.

```bash
docker compose -p spotify-demo stop
```

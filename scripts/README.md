# Скрипты стенда и генератор Kafka

[Быстрый старт](../README.md#start) · [Все команды Bash](../README.md#lab) · [Генератор](#generator) · [PowerShell](#compose-send) · [Проверка Kafka](#kafka) · [Замеры Python](../sql/benchmark/README.md)

Все команды ниже рассчитаны на корень репозитория. Если терминал открыт в `scripts/`, сначала вернитесь на уровень выше.

```bash
cd ..
```

## Подготовка стенда

[lab](../lab) вызывает скрипты в нужном окружении. Для обычного старта достаточно одной команды.

```bash
bash ./lab up
```

| Файл | Что делает |
|---|---|
| [check.sh](check.sh) | Проверяет Docker, Linux-контейнеры, конфигурацию Compose и порты. Учитывает уже работающие контейнеры этого проекта. |
| [download.sh](download.sh) | Скачивает зафиксированную версию CSV с Hugging Face и сверяет [SHA-256](dataset.sha256). Сохраняет файл в `data/Top_spotify_songs.csv`. |
| [ddl.sh](ddl.sh) | [Собирает и применяет SQL](../sql/ddl/README.md) в порядке номеров файлов. |
| [stream_generator.py](stream_generator.py) | Читает очередную порцию CSV и отправляет сообщения в топик `spotify_stream`. |
| [benchmark.py](benchmark.py) | Сравнивает шесть вариантов запроса к ClickHouse. [Команды запуска и результаты](../sql/benchmark/README.md). |
| [common.sh](common.sh) | Содержит общие функции Bash. Его подключают остальные скрипты. |
| [services.sh](services.sh) | Подготавливает окружение PostgreSQL и Airflow внутри контейнеров. Docker вызывает его сам. |

Проверить порты и настройки без запуска сервисов.

```bash
bash ./lab check
```

Скачать или проверить только CSV.

```bash
bash ./lab download
```

Та же операция в PowerShell.

```powershell
docker compose run --rm --no-deps download
```

Если контрольная сумма не совпала, скрипт сохранит существующий файл. Перенесите его из `data/` в другое место и повторите загрузку. Для генератора нужен именно исходный CSV с 25 колонками.

<a id="generator"></a>

## Отправка из Bash

После запуска стенда отправьте одну порцию.

```bash
bash ./lab send
```

[Все размеры порций и режимы отправки из Bash](../README.md#send)

Если при прямом запуске Python в Ubuntu появляется `ModuleNotFoundError: No module named 'confluent_kafka'`, используйте команду выше. Она запускает одноразовый контейнер с установленным клиентом Kafka, доступом к `kafka:9092`, CSV и тому с позицией чтения. Адрес брокера доступен внутри сети Compose.

### Как сверить числа

Каждая исходная запись уходит целиком. Генератор пропускает заголовок и передаёт все 25 полей как строки. Дополнительные сообщения идут в тот же топик. В консоли сравните сумму трёх счётчиков с полем «Kafka подтвердила». Поле «Всего отправлено» учитывает предыдущие запуски.

| Последовательность на свежем стенде | Оригиналы | Копии с браком | Битый JSON | За вызов | Всего |
|---|---:|---:|---:|---:|---:|
| Первая порция по умолчанию | 100 | 10 | 4 | 114 | 114 |
| Затем ещё 30 строк | 30 | 3 | 1 | 34 | 148 |
| Затем один битый JSON | 0 | 0 | 1 | 1 | 149 |

Для второй строки таблицы выполните после стандартной порции следующую команду.

```bash
bash ./lab send --count 30
```

Для третьей строки отправьте отдельное сообщение с ошибкой синтаксиса.

```bash
bash ./lab send --broken
```

Второй вызов читает строки 101–130. Подмены приходятся на 110, 120 и 130, а битый JSON на 125. После третьего вызова следующей останется строка 131. При запуске с другой позиции числа могут отличаться.

### Повторный запуск

В томе `generator_state` файл `position.json` хранит SHA-256 файла, позицию чтения в байтах и два счётчика для записей CSV и сообщений Kafka. Генератор сверяет контрольную сумму перед отправкой. Второй процесс с тем же томом не запустится одновременно. В конце файла генератор отправит остаток и остановится. Следующий вызов сообщит, что новых записей нет.

Позиция сохраняется после подтверждения всей порции брокером. Большие запросы разбиваются на порции по 100 исходных записей. При аварии между доставкой и сохранением позиции часть последней порции может прийти повторно. Перед повтором после сбоя проверьте смещения и строки в `staging.spotify_raw`.

<a id="compose-send"></a>

## Отправка из PowerShell через Docker Compose

Выберите один вариант после [запуска стенда](../README.md#compose). Эти команды работают и в Bash. Они используют ту же позицию чтения, что и `lab send`, если выбран тот же Docker Engine и проект.

Стандартная порция из 100 строк CSV. Если в файле осталось хотя бы 100 строк, Kafka получит 114 сообщений.

```powershell
docker compose run --rm generator
```

Небольшая порция из 30 строк. Сразу после первой стандартной порции это строки 101–130 и четыре дополнительных сообщения.

```powershell
docker compose run --rm generator --count 30
```

Все 13 видов подмен за один запуск с начала файла. Получится 148 сообщений с учётом пяти битых JSON.

```powershell
docker compose run --rm generator --count 130
```

Большая порция из 1 000 строк. С добавками получится 1 140 сообщений.

```powershell
docker compose run --rm generator --count 1000
```

Следующие 100 строк без искусственных ошибок.

```powershell
docker compose run --rm generator --no-errors
```

Только 20 исходных строк для короткой проверки.

```powershell
docker compose run --rm generator --count 20 --no-errors
```

Только 1 000 исходных строк для накопления данных перед замерами.

```powershell
docker compose run --rm generator --count 1000 --no-errors
```

Один битый JSON. Следующая строка CSV останется на месте.

```powershell
docker compose run --rm generator --broken
```

Справка по параметрам без отправки сообщений.

```powershell
docker compose run --rm generator --help
```

<a id="kafka"></a>

## Топик, партиции и lag

Проверить топик. Ожидаются партиции 0, 1 и 2. По ним по кругу распределяются все сообщения, включая ошибки.

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic spotify_stream
```

Посмотреть, сколько сообщений осталось прочитать ClickHouse.

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group clickhouse_spotify_group
```

Проверить отдельно группу Airflow.

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group airflow_kafka_watcher_group
```

Для каждой партиции сравните `CURRENT-OFFSET` с `LOG-END-OFFSET`. Разница даёт `LAG`. Повторите команду после отправки. Небольшую порцию потребители могут успеть прочитать до первого измерения. Нулевой lag означает, что группа подтвердила чтение до конца партиции. Завершение ETL проверьте отдельно [в Airflow](../dags/README.md).

### Что посмотреть в DBeaver

Откройте [20-quality.sql](../sql/checks/20-quality.sql) и выполните первые три запроса. Первый показывает число сообщений в партициях, второй группирует причины брака, третий выводит по одному примеру каждой ошибки. На свежем стенде после стандартной порции ожидаются 38 сообщений в каждой партиции. ClickHouse записывает данные блоками, поэтому после подтверждения Kafka может пройти несколько секунд.

| Номер в первом цикле | Что меняется в копии | `error_reason` |
|---|---|---|
| 10 | `duration_ms = -1` | `invalid_duration` |
| 20 | `snapshot_date = 2025-02-31` | `invalid_snapshot_date` |
| 30 | `spotify_id = bad-id` | `invalid_track_id` |
| 40 | Пустое поле `artists` | `missing_track_metadata` |
| 50 | `country = ZZ` | `invalid_market` |
| 60 | `daily_rank = 51` | `invalid_rank` |
| 70 | `popularity = 101` | `invalid_popularity` |
| 80 | `daily_movement = -50` | `invalid_movement` |
| 90 | `is_explicit = unknown` | `invalid_explicit` |
| 100 | `danceability = 1.5` | `invalid_audio_ratio` |
| 110 | `key = 12` | `invalid_music_feature` |
| 120 | `tempo = -1` | `invalid_audio_measurement` |
| 130 | `album_release_date = not-a-date` | `invalid_album_date` |

Начиная со строки 140 цикл подмен повторяется. Если исходная строка сама содержит ошибку, [классификатор](../sql/ddl/03-quality.sql) выбирает первую причину по порядку условий. Для битого JSON причина всегда `kafka_json_parse_error`. В `_raw_message` виден исходный текст, а в `_error` сообщение парсера. До завершения ETL для новых строк допустимо `balanced = 0`. После загрузки каждой порции ожидается `balanced = 1`.

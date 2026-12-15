# Аналитика ежедневных чартов Spotify

Стенд для обработки исторических чартов Spotify в Apache Kafka, ClickHouse и Apache Airflow. Одна строка в исходных данных описывает позицию трека на конкретном рынке в день снимка.

Стенд загружает CSV и создаёт три слоя ClickHouse. Вручную отправленные сообщения Kafka автоматически попадают в сырой слой. Генератор и DAG переноса из raw в clean и карантин пока не подключены. Сразу после первого запуска таблицы пусты.

## Запуск на Linux, macOS и Windows

Стенд запускается через Docker Compose из корня репозитория. Все скрипты подготовки выполняются внутри Linux-контейнеров. На компьютере нужны Git и Docker с Compose. Для этого проекта используются Docker Engine 25+ и Compose 2.20.2+.

| Система | Где выполнять команды |
|---|---|
| Linux | Терминал с доступом к Docker Engine и плагином Compose |
| macOS, Intel или Apple Silicon | Терминал с запущенным Docker Desktop |
| Windows | PowerShell с запущенным Docker Desktop в режиме Linux containers |
| Windows с Docker Engine в Ubuntu WSL2 | Терминал Ubuntu с запущенным Docker Engine |

Выберите один Docker Engine для всех операций с проектом. У Docker Desktop и отдельного Docker Engine в WSL свои контейнеры и тома. Освободите порты 8080 и 8123. При первом запуске Docker скачает образы из Docker Hub, пакеты Python из PyPI и датасет с Hugging Face.

```text
git clone https://github.com/WhiteHusky555/Spotify-charts-data-pipeline.git
cd Spotify-charts-data-pipeline
docker compose version
```

### Пароль текущего сеанса

Задайте `LAB_PASSWORD` в терминале. При первом запуске придумайте пароль. При следующих запусках с теми же томами используйте прежнее значение. Если переменная уже задана, этот шаг можно пропустить. Не сохраняйте пароль в репозитории. При вводе символы скрыты.

**Bash или Zsh** (Linux, macOS, WSL2)

```bash
printf 'Пароль стенда: '
read -rs LAB_PASSWORD
export LAB_PASSWORD
printf '\n'
```

**PowerShell** (Windows)

```powershell
$env:LAB_PASSWORD = [System.Net.NetworkCredential]::new('', (Read-Host 'Пароль стенда' -AsSecureString)).Password
```

### Одинаковая команда для всех систем

```text
docker compose up --build -d --wait
```

1. Контейнер `download` скачивает [Top_spotify_songs.csv](https://huggingface.co/datasets/VictorHu0602/spotifymusic_73countries) и проверяет SHA-256. В файле 1 728 382 записи и 25 колонок, объём 408 МБ. При повторном запуске проверяется локальная копия в `data/`. Если её содержимое изменилось, перенесите файл в другое место и повторите запуск.
2. После успешной проверки данных запускаются PostgreSQL, Kafka и ClickHouse. Контейнер `kafka-init` создаёт топик `spotify_stream` с тремя партициями.
3. Контейнер `ddl` разворачивает три слоя ClickHouse. Затем `airflow-init` выполняет миграции PostgreSQL, создаёт администратора и проверяет подключения `spotify_clickhouse` и `kafka_default`.
4. Запускаются scheduler, triggerer и webserver. Команда ждёт, пока Airflow подтвердит готовность всех трёх компонентов через HTTP.

| Сервис | Адрес на компьютере | Пользователь |
|---|---|---|
| Airflow | [127.0.0.1:8080](http://127.0.0.1:8080) | `spotify` |
| ClickHouse, драйвер ClickHouse в DBeaver | `127.0.0.1:8123`, база `default` | `spotify` |

Kafka и PostgreSQL доступны только в сети Docker. Для доступа к Airflow и ClickHouse с хоста используется пароль, заданный при запуске. Если для выхода в интернет нужен прокси, задайте `HTTPS_PROXY`, `HTTP_PROXY` и `NO_PROXY` в окружении. Для скачивания базовых образов настройте также прокси Docker Engine.

## Управление стендом

Команды одинаковы в PowerShell, Bash и Zsh. Для повторного запуска используйте ту же команду `docker compose up --build -d --wait` с заданным паролем.

| Команда | Назначение |
|---|---|
| `docker compose ps -a` | Состояние сервисов и код завершения этапов подготовки |
| `docker compose logs --tail 50 download kafka-init ddl airflow-init` | Журналы подготовки |
| `docker compose run --rm --no-deps download` | Скачать или проверить CSV отдельно |
| `docker compose run --rm --no-deps ddl` | Повторно выполнить DDL на работающем стенде с заданным паролем |
| `docker compose run --rm --no-deps -T ddl --print` | Вывести полный SQL без выполнения |
| `docker compose stop` | Остановить проект с сохранением данных |

В Bash доступен и прежний [скрипт lab](lab). Команда `bash ./lab up` проверяет порты, при необходимости запрашивает пароль и запускает тот же Compose. Остальные команды перечислены в `bash ./lab help`.

## Слои ClickHouse

[Скрипт развёртывания](scripts/ddl.sh) выполняет [пронумерованные файлы](sql/ddl/) в порядке возрастания. В случае ошибки он показывает имя файла и останавливается. Уже выполненные команды сохраняются. После исправления повторите запуск Compose. Условие `IF NOT EXISTS` сохраняет существующие объекты и данные. Для изменения существующей схемы нужна отдельная миграция.

| Слой | Назначение |
|---|---|
| `staging` | Таблица Kafka и MV записывают сообщения в `spotify_raw`. Срок хранения равен 30 дням с момента приёма. Представление `spotify_classified` определяет причину ошибки. Параметризованные представления разделяют строки одного окна на чистые и ошибочные |
| `storage` | Таблица `spotify_clean` хранит типизированные записи по месяцам чарта. Доступны индексы по времени загрузки и треку, а также проекция `by_track` |
| `data_marts` | При вставке в clean обновляются состояния агрегатов. Для чтения результатов в DBeaver предназначены `market_daily_view` и `track_daily_view` |

Витрина рынка показывает длительность подборки, среднюю популярность и 95-й перцентиль длительности трека. Витрина трека показывает число стран в чарте и топ-10, а также лучшее место. Для строк без страны используется метка `UNSPECIFIED`. Они сохраняются в срезе по рынкам и исключаются из расчёта числа стран.

### Запросы для DBeaver

* [Схема, индексы и проекция](sql/checks/10-schema.sql)
* [Партиции, причины ошибок и баланс по окнам](sql/checks/20-quality.sql)
* [Запросы к дневным витринам](sql/checks/30-marts.sql)
* [Сверка обеих витрин с чистыми данными](sql/checks/40-reconcile.sql)

Проверки можно запускать по отдельности. Для содержательной сверки витрин в `storage.spotify_clean` должны быть данные. Объединённый DDL для SQL-редактора доступен через команду с `--print`.

## Проверка запуска

```text
docker compose ps -a
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic spotify_stream
```

Ожидаются шесть работающих сервисов и четыре завершённых контейнера. Для `download`, `kafka-init`, `ddl` и `airflow-init` состояние `Exited (0)` означает успешное завершение. При ненулевом коде посмотрите журнал соответствующего контейнера.

У топика должны быть партиции 0, 1 и 2. Откройте [Airflow health](http://127.0.0.1:8080/health) и проверьте поля `metadatabase`, `scheduler`, `triggerer`. У каждого ожидается статус `healthy`. Запрос к [ClickHouse ping](http://127.0.0.1:8123/ping) должен вернуть `Ok.`

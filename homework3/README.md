# Сервис модерации объявлений

## Подготовка окружения

Перейдите в папку проекта и активируйте виртуальное окружение из корня репозитория:

```sh
cd /path/to/backend_avito
python3 -m venv .venv
source .venv/bin/activate
cd homework3
```

Установите нужные пакеты. `psycopg2-binary` и `sqlparse` устанавливаются отдельно, чтобы `yandex-pgmigrate` не пытался собирать `psycopg2` из исходников:

```sh
python -m pip install 'fastapi[standard]' asyncpg aiokafka psycopg2-binary sqlparse
python -m pip install yandex-pgmigrate --no-deps
```

## База данных и Kafka

Поднимите PostgreSQL и Redpanda, создайте топики и примените миграции:

```sh
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

Redpanda Console доступна по адресу http://localhost:8080. По умолчанию приложение подключается к PostgreSQL на `localhost:5435` и Kafka на `localhost:9092`; значения можно переопределить переменными `DATABASE_URL` и `KAFKA_BOOTSTRAP`.

## Запуск процессов

Каждую команду запускайте в отдельном терминале из папки `homework3` с активным виртуальным окружением:

```sh
fastapi dev main.py
```

```sh
python -m jobs.outbox_relay
```

```sh
python -m jobs.moderation_worker
```

Monitor запускается cron раз в пять минут. Откройте `crontab -e` и добавьте строку из `jobs/crontab.example`, заменив абсолютные пути на расположение своего проекта и виртуального окружения. Метрики дописываются в `logs/moderation_monitor.log`.

## Аудит и надёжность

После успешного ответа `/predict` и `/simple_predict` FastAPI записывает решение в фоне в `logs/predictions.jsonl`. Если сервис перезапустится после ответа, но до фоновой записи, аудит-событие может потеряться, потому что `BackgroundTasks` не хранит задачи надёжно; задачи модерации сохраняются в БД вместе с outbox-событием в одной транзакции и публикуются relay после восстановления Kafka.

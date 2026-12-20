# Сервис модерации объявлений

[Скринкаст работы сервиса — 1 мин 01 с](demo.mp4)

## Архитектура

`/predict` проверяет переданные данные. `/simple_predict` сначала проверяет Redis,
затем при промахе читает объявление из PostgreSQL и вызывает модель.
`/close` закрывает объявление и удаляет сохранённые результаты и кэш.

`/async_predict` создаёт задачу и событие outbox в одной транзакции. Relay
передаёт событие в Kafka, воркер сохраняет результат. Клиент читает его через
`/moderation_result/{task_id}`. Prometheus собирает метрики API, relay и воркера,
Grafana показывает их на дашборде.


## Подготовка окружения

Перейдите в папку проекта и активируйте виртуальное окружение из корня репозитория:

```sh
cd /path/to/backend_avito
python3 -m venv .venv
source .venv/bin/activate
cd final_project
```

Установите нужные пакеты. `psycopg2-binary` и `sqlparse` устанавливаются отдельно, чтобы `yandex-pgmigrate` не пытался собирать `psycopg2` из исходников:

```sh
python -m pip install -r requirements.txt
python -m pip install --no-deps -r requirements-migrations.txt
```

## База данных и Kafka

Поднимите PostgreSQL, Redis и Redpanda, создайте топики и примените миграции:

```sh
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

Redpanda Console доступна по адресу http://localhost:8080. По умолчанию приложение подключается к PostgreSQL на `localhost:5435`, Kafka на `localhost:9092` и Redis на `localhost:6379`.

## Запуск процессов

Каждую команду запускайте в отдельном терминале из папки `final_project` с активным виртуальным окружением:

```sh
fastapi dev main.py --host 0.0.0.0
```

Соединение с PostgreSQL освобождается до вызова модели. По закону Литтла число занятых соединений растёт с длительностью их удержания, поэтому ожидание модели быстро исчерпало бы пул.

```sh
python -m jobs.outbox_relay
```

```sh
python -m jobs.moderation_worker
```

Monitor запускается cron раз в пять минут. Откройте `crontab -e` и добавьте строку из `jobs/crontab.example`, заменив абсолютные пути на расположение своего проекта и виртуального окружения. Метрики дописываются в `logs/moderation_monitor.log`.

## Тесты

Из `final_project` с активным окружением и применёнными миграциями

```sh
python -m pytest -m "not integration"
python -m pytest -m integration
```

Для интеграционных тестов нужны PostgreSQL и Redis. Поднять их можно командой
`docker compose up -d --wait postgres redis`.

## Проверка мониторинга

После запуска API, relay и воркера метрики доступны на
[API](http://localhost:8000/metrics), [воркере](http://localhost:8001/metrics)
и [relay](http://localhost:8002/metrics). Prometheus показывает сбор метрик
в [Targets](http://localhost:9090/targets), правила в [Alerts](http://localhost:9090/alerts).
[Дашборд Grafana](http://localhost:3000/d/moderation) подключается автоматически.

Для ручной проверки cron-задачи

```sh
python -m jobs.moderation_monitor
```

Результат записывается в `logs/moderation_monitor.log`.

## Аудит и надёжность

После успешного ответа `/predict` и `/simple_predict` FastAPI записывает решение в фоне в `logs/predictions.jsonl`. Если сервис перезапустится после ответа, но до фоновой записи, аудит-событие может потеряться, потому что `BackgroundTasks` не хранит задачи надёжно; задачи модерации сохраняются в БД вместе с outbox-событием в одной транзакции и публикуются relay после восстановления Kafka.

## Нагрузочное тестирование

Поднимите PostgreSQL, Redis, Prometheus и Grafana и примените миграции, как описано выше. Запустите API с задержкой модели для нагрузки.

```sh
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 fastapi dev main.py --host 0.0.0.0
```

В другом терминале подготовьте 1000 объявлений и запустите k6.

```sh
python -m scripts.seed
docker compose run --rm k6 run -e RATE=60 -e DURATION=30s /scripts/k6.js
```

Для холодного прогона очистите Redis командой `docker compose exec -T redis redis-cli FLUSHALL`. Повторный запуск с теми же параметрами использует заполненный кэш. Цели и бюджет ошибок описаны в [SLO.md](SLO.md).

## Результаты нагрузки

Замеры сделаны до добавления bulkhead локально на одном процессе API, по 20 секунд на прогон. Для сравнения без ограничения задайте `MODEL_MAX_CONCURRENCY=0`. Модель ждала от 0,05 до 0,3 секунды. В таблице указана фактическая скорость завершённых запросов. Заданный поток может быть выше из-за ограничения k6 в 500 виртуальных пользователей.

| Задано, RPS | Факт, RPS | p50, мс | p95, мс | p99, мс | Ошибки | Попадания в кэш |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 10 | 4,11 | 6,99 | 9,83 | 0% | 100% |
| 30 | 30 | 5,41 | 10,02 | 12,89 | 0% | 100% |
| 60 | 60 | 4,78 | 9,26 | 13,05 | 0% | 100% |
| 800 | 798 | 0,78 | 1,20 | 3,68 | 0% | 99,46% |
| 1500 | 1202 | 289,90 | 725,37 | 818,93 | 26,62% | 36,96% |
| 3000 | 1216 | 523,89 | 766,51 | 975,65 | 39,91% | 19,09% |
| 6000 | 635 | 486,17 | 802,32 | 1020 | 41,67% | 19,24% |

Первое нарушение SLO доступности в этих замерах произошло при заданных 1500 RPS. При 800 RPS ошибок не было. На 1500 RPS процесс API использовал в среднем около 90% одного ядра, Redis сообщал об исчерпании пула соединений, а запросы получали 503 при перегрузке пула PostgreSQL. k6 также пропустил 5503 запуска из-за ограничения числа виртуальных пользователей. Точный предел лежит между проверенными режимами и требует более мелких шагов нагрузки.

При 300 RPS холодный кэш дал p95 251,72 мс и 81,04% попаданий, прогретый - 2,91 мс и 99,65%. На графике Grafana видны рост ошибок и снижение доли попаданий при высокой нагрузке.

![Grafana при высокой нагрузке](load/dashboard.png)

## Проверка алерта

Правило `SimplePredictErrorBudgetBurn` срабатывает, когда скорость расходования бюджета превышает 14,4 в окнах 1 час и 5 минут. Для демонстрации использовался свежий Prometheus, чтобы прошлые успешные запросы не разбавляли ошибки. Кэш был недоступен, поэтому запросы доходили до модели с `MODEL_FAILURE_RATE=0.2`.

Для повторения запустите временный Prometheus на другом порту из папки `final_project`.

```sh
docker run --rm --name homework6-alert-prometheus -p 9091:9090 \
  --add-host host.docker.internal:host-gateway \
  -v "$PWD/observability/prometheus:/etc/prometheus:ro" \
  prom/prometheus:v2.54.1 --config.file=/etc/prometheus/prometheus.yml
```

В другом терминале остановите обычный API, если он запущен, и запустите его для проверки.

```sh
REDIS_PORT=6399 MODEL_FAILURE_RATE=0.2 MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 \
  fastapi dev main.py --host 0.0.0.0
```

При уже подготовленных данных запустите нагрузку и откройте [алерты](http://localhost:9091/alerts). k6 может завершиться с кодом 99 из-за ожидаемых ошибок модели.

```sh
docker compose run --rm k6 run -e RATE=60 -e DURATION=90s /scripts/k6.js
```

После проверки остановите временный Prometheus через `Ctrl+C` и верните обычные настройки API.

![Алерт SimplePredictErrorBudgetBurn в состоянии firing](load/alert.png)


## Бонус 1. Ограничение модели

По умолчанию одновременно выполняется до 20 синхронных вызовов модели.
`MODEL_QUEUE_TIMEOUT_S=0.05` ограничивает ожидание места. При отказе API
возвращает 503 и `Retry-After: 1`. Значение `MODEL_MAX_CONCURRENCY=0`
отключает ограничение для сравнения.

Прогон на одном процессе API с задержкой модели 0,05–0,3 с. Запросы к
`/predict` создают нагрузку на модель без кэша. Предложенный поток 1600 RPS
выше проверенных 1500 RPS из пункта 7. Нагрузка длилась 15 секунд, затем
k6 отправлял 5 запросов в секунду ещё 15 секунд.

| Режим | p99 успешных при нагрузке | Ошибки при нагрузке | Пропущено запусков k6 | Восстановление |
|---|---:|---:|---:|---:|
| Без ограничения | 1820 мс | 3,76% | 2942 | 1,04 с |
| Лимит 20 | 394 мс | 92,83% | 277 | 1,28 с |

Восстановление измерено от конца предложенного потока до завершения первых
пяти подряд ответов 200 с задержкой до 500 мс. С лимитом ошибки во время
нагрузки в основном вызваны быстрыми отказами 503. В период восстановления
ошибки составили 1,33% с лимитом и 0% без него.

Для повторения запустите API с нужным значением лимита и повторите тест после
перезапуска API с `MODEL_MAX_CONCURRENCY=0`.

```sh
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 MODEL_MAX_CONCURRENCY=20 \
  python -m uvicorn main:app --host 0.0.0.0 --no-access-log
```

```sh
docker compose run --rm k6 run --quiet -e RATE=1600 -e DURATION=15s /scripts/bulkhead.js
```

## Бонус 2. Сквозной trace_id

API возвращает `X-Request-ID`, сохраняет его в outbox, relay передаёт его
в заголовке Kafka `trace_id`, а воркер использует при записи логов.

Для записи JSON-логов в файлы запустите процессы в отдельных терминалах
из `final_project` с активным окружением.

```sh
mkdir -p logs
python -m uvicorn main:app --host 0.0.0.0 --no-access-log > logs/api.log 2>&1
```

```sh
python -m jobs.outbox_relay > logs/relay.log 2>&1
```

```sh
python -m jobs.moderation_worker > logs/worker.log 2>&1
```

Пример из [скринкаста](demo.mp4). Для повторения выберите существующий
`item_id` из `load/item_ids.json`, подготовив объявления командой `python -m scripts.seed`.

```sh
curl -i -H 'X-Request-ID: demo-3948ebcc2881' -H 'Content-Type: application/json' \
  -d '{"item_id":541}' http://localhost:8000/async_predict
grep -F 'demo-3948ebcc2881' logs/{api,relay,worker}.log
```

В записи API вернул `{"task_id":130,"status":"pending"}` и заголовок
`X-Request-ID: demo-3948ebcc2881`. Строки трёх процессов

```json
{"timestamp": "2026-12-20T16:54:34.507958+00:00", "level": "INFO", "logger": "observability.tracing", "trace_id": "demo-3948ebcc2881", "message": "HTTP POST /async_predict"}
{"timestamp": "2026-12-20T16:54:35.488796+00:00", "level": "INFO", "logger": "outbox_relay", "trace_id": "demo-3948ebcc2881", "message": "Событие 28ee6009-958c-48fb-970b-61b3022b7301 отправлено"}
{"timestamp": "2026-12-20T16:54:35.986694+00:00", "level": "INFO", "logger": "moderation_worker", "trace_id": "demo-3948ebcc2881", "message": "Обработано: 28ee6009-958c-48fb-970b-61b3022b7301 (новое=True)"}
```

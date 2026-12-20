from prometheus_client import Counter, Gauge, Histogram


HTTP_REQUESTS_TOTAL = Counter("http_requests_total", "Количество HTTP-запросов", ["method", "path", "status"])

# Бакеты охватывают миллисекунды для кэша и задержку модели до 6 секунд.
HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "http_request_duration_seconds",
    "Длительность HTTP-запросов",
    ["method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 4, 6, 8, 10),
)
HTTP_IN_FLIGHT_REQUESTS = Gauge("http_in_flight_requests", "Количество запросов в обработке")

MODEL_PREDICTIONS_TOTAL = Counter("model_predictions_total", "Результаты вызовов модели", ["result"])
MODEL_PREDICTION_DURATION_SECONDS = Histogram(
    "model_prediction_duration_seconds",
    "Время работы модели",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 4, 6, 8, 10),
)
CACHE_REQUESTS_TOTAL = Counter("cache_requests_total", "Обращения к кэшу", ["result"])

MODERATION_MESSAGES_TOTAL = Counter("moderation_messages_total", "Результаты обработки сообщений", ["status"])
MODERATION_RETRIES_TOTAL = Counter("moderation_retries_total", "Повторы после временных ошибок")
MODERATION_DLQ_TOTAL = Counter("moderation_dlq_total", "Сообщения, отправленные в DLQ")
MODERATION_TASK_E2E_SECONDS = Histogram(
    "moderation_task_e2e_seconds", "Время от создания задачи до сохранения результата",
    buckets=(0.1, 0.5, 1, 2, 5, 10, 20, 40, 60, 120, 300),
)

OUTBOX_UNPUBLISHED = Gauge("outbox_unpublished", "Число неотправленных событий")
OUTBOX_OLDEST_UNPUBLISHED_AGE_SECONDS = Gauge(
    "outbox_oldest_unpublished_age_seconds", "Возраст старого неотправленного события"
)

MODEL_IN_FLIGHT = Gauge("model_in_flight", "Число одновременных вызовов модели")
MODEL_REJECTED_TOTAL = Counter("model_rejected_total", "Запросы, отклонённые очередью модели")

# SLO для /simple_predict

## Доступность

Цель - не менее 99,5% ответов без 5xx за 30 дней. Это стартовый уровень для
сервиса модерации, который допускает краткие сбои модели и зависимостей с
бюджетом 0,5% запросов.

SLI за 30 дней

```promql
sum(increase(http_requests_total{job="api", path="/simple_predict", status!~"5.."}[30d]))
/
sum(increase(http_requests_total{job="api", path="/simple_predict"}[30d]))
```

Бюджет ошибок равен 0,005 от числа запросов за 30 дней.

При 60 RPS за 30 дней ожидается 155 520 000 запросов. Бюджет составляет
777 600 ответов с 5xx.

## Задержка

Цель - не менее 95% ответов за 1 секунду или быстрее за 30 дней. Порог
оставляет запас к задержке модели 0,05–0,3 секунды при нагрузочном тесте.

SLI за 30 дней

```promql
sum(increase(http_request_duration_seconds_bucket{job="api", path="/simple_predict", le="1.0"}[30d]))
/
sum(increase(http_request_duration_seconds_count{job="api", path="/simple_predict"}[30d]))
```

Бюджет медленных ответов равен 0,05 от числа запросов за 30 дней.

При 60 RPS это 7 776 000 ответов дольше секунды за 30 дней.

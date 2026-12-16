# ClickPulse

ClickPulse собирает продуктовые события и показывает динамику активности по проектам. FastAPI принимает события через REST, Kafka буферизует поток, воркер записывает события пакетами в ClickHouse, а Redis кеширует отчёты на 10 секунд.

```text
Клиент → FastAPI → Kafka → воркер → ClickHouse
Клиент ← FastAPI ← Redis / ClickHouse
Prometheus → метрики FastAPI и воркера → Grafana
```

## Запуск

Запустите Docker Desktop и выполните в папке проекта:

```powershell
docker compose up --build -d
docker compose ps
```

| Интерфейс | Адрес |
|---|---|
| Аналитика ClickPulse | http://localhost:8000 |
| Swagger UI | http://localhost:8000/docs |
| Grafana | http://localhost:3001/d/clickpulse |
| Алерты Prometheus | http://localhost:9090/alerts |

На панели ClickPulse нажмите **Добавить демособытия**. Отчёт проекта `demo` обновляется каждые 10 секунд. Grafana автоматически загружает дашборд из репозитория. При первом запуске используйте `admin` / `admin` или задайте `GRAFANA_PASSWORD` перед созданием контейнеров.

## API

`POST /api/v1/events` принимает одно событие. Обязательные поля: `project`, `name`, `user_id`. Время `occurred_at` передаётся по RFC 3339 с часовым поясом. По умолчанию API подставляет текущее время UTC.

```powershell
$event = @{
    event_id = [guid]::NewGuid().ToString()
    project = 'demo'
    name = 'button_click'
    user_id = 'visitor-42'
    path = '/pricing'
    occurred_at = [DateTimeOffset]::UtcNow.ToString('o')
} | ConvertTo-Json
Invoke-RestMethod http://localhost:8000/api/v1/events -Method Post -ContentType 'application/json' -Body $event
Invoke-RestMethod 'http://localhost:8000/api/v1/projects/demo/report?window=1h'
```

HTTP `202 Accepted` означает, что Kafka подтвердила приём. При повторной отправке передавайте тот же `event_id` и исходные поля события. Воркеры собирают до 500 сообщений за пакет с ожиданием до 500 мс после первого чтения. Они подтверждают смещения Kafka после успешной записи. ClickHouse дедуплицирует события по паре `(project, event_id)`, а запросы используют `FINAL`, чтобы учесть дедупликацию до фонового слияния данных.

`GET /api/v1/projects/{project}/report` возвращает число событий, оценку числа уникальных пользователей, до десяти популярных типов событий и временной ряд в UTC. Доступные окна — `1h`, `24h`, `7d`. Заголовок `X-Cache` показывает результат чтения кеша. При сбое Redis отчёт строится напрямую из ClickHouse.

## Проверка и мониторинг

```powershell
docker compose exec api python scripts/smoke.py
```

Скрипт создаёт отдельный проект, проверяет валидацию запроса, публикует событие дважды и сверяет итоговый отчёт, временной ряд и ответы из Redis. На Grafana видны скорость приёма и записи, размер пакетов, задержка до ClickHouse, обращения к кешу, время ответа отчётов и доступность сервисов. Правила Prometheus обнаруживают недоступность сервиса, повторяющиеся ошибки зависимостей и рост задержки обработки. Состояния правил доступны в Prometheus, метрика `ALERTS` доступна через источник данных Grafana.

Конфигурация рассчитана на локальный запуск. Опубликованные порты ограничены loopback, а API различает проекты по имени и работает без аутентификации. Для повторного запуска используйте `docker compose down` и `docker compose up -d`; данные ClickHouse, Kafka и мониторинга хранятся в именованных томах.

Цифры из резюме (ускорение отчётов в 6 раз, ответы до 50 мс и реакция на сбои за 2 минуты) требуют замеров с заданной нагрузкой и базой сравнения. Описанные метрики и сквозной smoke-тест проверяют другие свойства системы и сами по себе этих цифр не подтверждают.

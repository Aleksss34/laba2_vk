# Практическая №2 — Streaming vs Batch

Демонстрационный конвейер событий заказов на Go, Redpanda (Kafka API) и PostgreSQL.

## Запуск

```bash
docker compose up --build -d
```

Проверка контейнеров:

```bash
docker compose ps
docker compose logs producer stream-worker batch-worker
```

Проверка результатов:

```bash
docker compose exec postgres psql -U app -d events -c "SELECT count(*) AS streaming_unique FROM stream_events;"
docker compose exec postgres psql -U app -d events -c "SELECT count(*) AS batch_unique FROM batch_events;"
```

Ожидаемый результат: по 20 уникальных событий в каждой таблице. Producer намеренно отправляет 4 повторных сообщения (всего 24 записи), поэтому первичный ключ `event_id` и `ON CONFLICT DO NOTHING` обеспечивают идемпотентную запись.

## Остановка и очистка

```bash
docker compose down
# Полный сброс БД и файлового набора:
docker compose down -v
rm -f data/events.jsonl
```

## Важное замечание

Это учебная демонстрация at-least-once доставки с идемпотентным потребителем, а не математическая гарантия exactly-once во всей распределённой системе. Offset Kafka подтверждается после успешной записи в PostgreSQL. При сбое до подтверждения сообщение может прийти повторно, но повторная вставка не создаст дубликат благодаря первичному ключу.

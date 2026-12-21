# План реализации: очередь `impedance_queue` и консьюмер «временные ряды → тензор импеданса»

Вся реализация — в `MTZ_Phoenix` (новый Go-модуль). Задание пользователя (m07852):
вынести преобразование «временные ряды → тензор импеданса (Profiles.dat)» в отдельную очередь
RabbitMQ и отдельный консьюмер, изолировав тяжёлые CPU/memory-вычисления от API-сервиса.

## 0. Состояние репозитория и что уже есть

- `MTZ_Phoenix/` — пустой git-репозиторий (branch `main`, remote `MikhailRakov/MTZ_Pheonix`),
  только `README.md` (в нём неразрешённые конфликтные маркеры `<<<<<<< HEAD … ======= … >>>>>>>`)
  и `.gitignore`. Конфликтные маркеры убрать.
- Go 1.27.5 локально (в go.mod ставить `go 1.24` — как в остальных репо, для совместимости с
  `golang:1.24-alpine` в CI). GOMODCACHE уже содержит `amqp091-go@v1.10.0`, `aws-sdk-go-v2`
  (s3 v1.96.4 / v1.101.0), `logrus`, `testify v1.10.0`, `httprouter`, `godotenv`, `cleanenv`.
  **PostgreSQL-драйвер не закэширован**, proxy.golang.org доступен (HTTP 200) — если брать
  pgx/lib/pq, `go mod tidy` скачает.
- Docker-сокета нет (testcontainers локально не запустить), локального rabbitmq-server нет,
  порт 8080 занят. Интеграционные тесты RabbitMQ писать через `TEST_RABBITMQ_URL` (skip при
  отсутствии) + docker-compose для CI/разработчика.
- `MTZ_S` (модуль `3dmtzinversionservice`, go 1.24.4) — пример стиля: `cmd/main/main.go`,
  `internal/{config,handlers,middleware,rabbitmq,user}`, `pkg/logging` (logrus, `GetLogger()`),
  `internal/rabbitmq/manager.go` (Manager + lazy reconnect, `QueueCalculation = "calculation_tasks"`,
  `QueueDeclare(queueName, true, false, false, false, nil)` — БЕЗ DLX-аргументов; для новой очереди
  нужны свои аргументы, поэтому Manager не переиспользовать напрямую, а сделать в MTZ_Phoenix
  свой пакет `internal/rabbitmq` по образцу).
- `MTZ_MSQ/consumer` (модуль `main_queues_server`) — образец консьюмера: `permanentError`/`isPermanent`,
  `retryBackoff`, reconnect 5→60 с, dedupe по `status.json`, ручной ack, `Dockerfile`,
  `entrypoint.sh`, `README.md` с требованием поднять `consumer_timeout` брокера (если обработка
  > 30 мин — для impedance обычно секунды-минуты, но на больших рядах стоит помнить).

## 1. Архитектура (целевая)

```
Клиент (тонкий)          API-сервис (cmd/api)                  RabbitMQ                 Консьюмер (cmd/consumer)
  POST времянные ряды ──► валидация формата ──► store raw ──► publish impedance_queue ──► prefetch=1, manual ack
  (ссылку/файл)            task_id (uuid)           persistent msg (task_id, input_path,    ┌─ idempotency: task status
  GET /tasks/{id} ◄──── статус/результат ◄────── result store (Postgres or S3) ◄─────────┤─ run DSP (internal/impedance)
                                                               DLX/retry ◄── nack/requeue ┤─ save result + status
                                                               webhook callback_url ──────►│─ publish complete event
```

- **Очередь** `impedance_queue`: `durable=true, auto_delete=false`, `x-dead-letter-exchange=impedance_dlx`,
  `x-dead-letter-routing-key=impedance_failed`. Сообщения: `DeliveryMode: amqp.Persistent` (delivery_mode=2),
  `ContentType: application/json`, `MessageId = task_id`.
- **Retry с экспоненциальной задержкой**: вариант A — TTL-retry-очередь `impedance_retry`
  (per-message `Expiration` 5s/15s/45s/2m/5m, `x-dead-letter-exchange=""` + `x-dead-letter-routing-key=impedance_queue`);
  вариант B — счётчик по `x-death` в заголовках. Выбрать A (предсказуемо, не требует политики брокера);
  после N попыток (по `x-death` count ≥ maxRetries, напр. 5) сообщение уходит в DLX-очередь
  `impedance_dead` (просмотр/ручной разбор), статус задачи — `failed` с описанием.
- **Идемпотентность**: результат и статус хранятся по `task_id`; перед обработкой читается статус:
  `done` → `Ack(false)` без пересчёта; `processing` свежий (updated_at < 5 мин) → другой воркер,
  `Ack`/подождать; `pending`/`failed` → обработать. Повторная запись результата — upsert по task_id.
  В TTL-retry сообщение переносится с тем же `task_id` (MessageId).
- **Ошибки**:
  - успех → `msg.Ack(false)`;
  - временная (S3/БД/сеть недоступна, timeout) → `msg.Nack(false, true)` (requeue) или отправить в retry-очередь
    с backoff (лучше retry-очередь, чтобы не крутить hot-loop); после N попыток → DLX;
  - постоянная (некорректные данные/формат/параметры) → `msg.Ack(false)` + сохранить статус `failed`
    с описанием ошибки (не зацикливать очередь).
  Транспортный слой берёт семантику из `MTZ_MSQ/consumer/main/consumer.go` (`permanentError`,
  `isPermanent`, `retryTransient`).
- **API-сервис** (`cmd/api`, порт 8081 по умолчанию, отдельно от MTZ_S):
  - `POST /api/impedance/tasks` — принять вход (upload time-series файла или ссылку `input_path`),
    провалидировать (формат/размер/fs), сохранить сырые данные в S3/локальное хранилище,
    опубликовать сообщение, вернуть `{task_id, status}` (201);
  - `GET /api/impedance/tasks/{task_id}` — статус `{task_id, status, created_at, updated_at, error, result_summary}`;
  - `GET /api/impedance/tasks/{task_id}/result` — тензор (n_freq, 2, 2) комплексных + ошибки + палитра
    статуса; при `done`; 404/409 если ещё не готово;
  - `POST /api/impedance/tasks/{task_id}/complete` — callback (если используется) — валидировать подпись/секрет,
    обновить статус;
  - опционально SSE `GET /api/impedance/tasks/{task_id}/events` — события смены статуса.
  - Валидация параметров: `sampling_rate > 0`, `notch_freq >= 0`, `segment_length` степень 2 (≥ 16),
    `robust_method` из whitelist (`mahalanobis`, `none`, …).
- **Хранилище результатов** (рекомендация — PostgreSQL, т.к. нужны статусы/история/запросы):
  таблица `impedance_tasks`:
  `task_id text PK, status text, input_path text, params jsonb, error text, result_key text,
  created_at timestamptz, updated_at timestamptz, completed_at timestamptz, attempts int`.
  Тензор — либо jsonb/bytea в той же таблице (`freq double precision[]`, `z real[][2][2]` сложно → jsonb
  или отдельная таблица `impedance_results(task_id, n_freq, freqs float8[], zxx jsonb, ...)`),
  либо отдельный ключ в S3 (`impedance/results/{task_id}.json`), а в БД ссылка. Для простоты и
  атомарности: БД хранит JSON результата (`result jsonb`) + `result_key` в S3 для больших.
  Если PostgreSQL нежелателен — S3/файловое хранилище статусов (`status.json` по `task_id`),
  как в MTZ_MSQ; но по заданию «БД (PostgreSQL) или объектное хранилище» — выбрать одно и
  зафиксировать. **Минимальное решение без новых зависимостей и без инфраструктуры: хранилище
  файловое/S3** (`impedance/tasks/{task_id}.json`) с интерфейсом `TaskStore` — легко тестируется
  и заменяется на Postgres. Рекомендация: интерфейс `Store` + реализация `FileStore` (или S3)
  сейчас, Postgres — адаптер позже.
- **Событие завершения**: consumer публикует в `impedance_events` (exchange topic) с `task_id`/статусом,
  при заданном `callback_url` — HTTP POST с ретраями; фронтенд (тонкий) опрашивает `GET /tasks/{id}`
  или SSE.
- **Метрики**: endpoint `/metrics` в API (Prometheus text format, без внешней зависимости или
  `prometheus/client_golang`): `impedance_queue_messages`, `impedance_queue_consumers`,
  `impedance_queue_unacked`, `impedance_consumer_processing_seconds` (histogram),
  `impedance_tasks_total{status}`. Consumer периодически вызывает `QueueInspect` и пишет gauge
  (messages/consumers); `impedance_queue_unacked` считается в процессе консьюмера: +1 при получении
  доставки, −1 после ack/nack (QueueInspect в amqp091 не отдаёт unacked, поэтому точное значение
  знает только сам консьюмер; при prefetch=1 это 0/1).
  Логирование — через `pkg/logging` (logrus): task_id, длительность, статус; без секретов.
  Алерт на рост очереди — описать в README/конфиге (порог, напр. > 100 сообщений).

## 2. Структура каталогов `MTZ_Phoenix`

```
MTZ_Phoenix/
  go.mod                      module mtz_phoenix (go 1.24)
  cmd/
    api/main.go               API-сервис: HTTP, publish задач, статус/результат
    consumer/main.go          консьюмер impedance_queue (supervisor, reconnect)
  internal/
    config/config.go          env-конфиг (cleanenv или os.Getenv + defaults)
    impedance/                ПОРТ DSP (см. docs/02-impedance-dsp.md) — без HTTP/RabbitMQ
      complex.go formats.go scale.go dsp.go impedance.go units.go profiles.go archive.go
      *_test.go bеnch_test.go
    phoenix/                  парсер .TBL/.CLB/.CLC (порт phoenixParser.js) — нужен для масштабирования
      tbl.go cal.go *_test.go
    rabbitmq/                 соединение, объявление очередей (durable+DLX+retry), publish, consume
    impstore/                 TaskStore (статусы/результаты), FileStore/S3Store
    impjob/                   Task/Message-модели, валидация, обработка задачи (идемпотентность, DSP, сохранение)
    api/                      HTTP-хендлеры (POST/GET/result/metrics/events)
  pkg/logging/logging.go      logrus (как в MTZ_S)
  Dockerfile                  multi-stage golang:1.24-alpine → alpine (api и consumer — один образ, разный CMD)
  docker-compose.yml          rabbitmq + api + consumer (+ postgres при выборе БД)
  .github/workflows/ci.yml    go build/vet/test (+ интеграционные с rabbitmq сервисом)
  docs/                       эти файлы-указания
```

## 3. Формат сообщения очереди (по заданию)

```json
{
  "task_id": "uuid",
  "input_path": "s3://bucket/raw/station_001.bin",
  "params": {
    "sampling_rate": 150.0,
    "notch_freq": 50.0,
    "segment_length": 4096,
    "robust_method": "mahalanobis"
  },
  "callback_url": "https://api.example.com/tasks/{task_id}/complete"
}
```
`input_path` поддерживает `s3://bucket/key` (AWS SDK) и локальный путь (`file://`/путь) — для тестов.
Реализовано в `internal/impjob/s3source.go` (`S3InputSource` + `MultiInputSource`): переменные те же, что в MTZ_S
(`AWS_S3_ENDPOINT`, `AWS_S3_REGION`, `AWS_S3_BUCKET_NAME`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
опционально `AWS_S3_PATH_STYLE=1`); `s3:///key` — бакет по умолчанию. Отсутствующий объект — временная ошибка
(retry), `AccessDenied`/некорректный путь — постоянная. API проверяет синтаксис `s3://` и наличие настроек S3 при
создании задачи (400). Тесты: `internal/impjob/s3source_test.go` (fake S3 на httptest), `internal/api/server_test.go`.

## 4. Тестирование

- Юнит: `internal/impedance` — перенос тестов `phoenixImpedance.test.js` (fft, hannWindow, lowpassFir,
  estimateImpedanceSpectra на синтетике, impedanceToAp3dmt = -conj, buildPhoenixProfilesDat формат;
  посимвольное сравнение с JS-эталоном на малом векторе); `internal/impjob` — успех/временная/
  постоянная ошибка/идемпотентность (повторное сообщение со статусом done → Ack без DSP);
  `internal/rabbitmq` — сборка аргументов очереди; `internal/api` — хендлеры httptest.
- Интеграционные: `TEST_RABBITMQ_URL` (docker-compose поднимает rabbitmq:3-management) — объявление
  очередей, публикация → консьюмер → статус; проверить durable/DLX/retry/requeue. Пропуск, если
  переменная не задана (skip), чтобы `go test ./...` проходил без Docker.
- Бенчмарки: `BenchmarkEstimateImpedance_690k` (≈690 000 отсчётов — верхняя граница по заданию),
  `BenchmarkEstimateImpedance_2400Hz`, `BenchmarkBuildProfilesDat`; в README — ориентир времени
  для оценки числа экземпляров консьюмера.
- `go build ./... && go vet ./... && go test ./...` — обязательны после правок.

## 5. Развёртывание

- `Dockerfile`: multi-stage; `go build -ldflags="-w -s" -o /app/api ./cmd/api` и `... -o /app/consumer ./cmd/consumer`;
  runtime alpine, non-root, CGO_ENABLED=0.
- `docker-compose.yml`: `rabbitmq:3-management` (env RABBITMQ_DEFAULT_USER/PASS), `api` (depends_on,
  порт 8081), `consumer` (можно `deploy.replicas`/несколько `docker compose up --scale consumer=3`),
  общие `RABBITMQ_URL`, `S3_*`, том для файлового хранилища.
- CI (`.github/workflows/ci.yml`): go 1.24, `go vet ./...`, `go test ./...`; job с сервисом rabbitmq
  (GitHub Actions services) для интеграционных тестов; сборка образов по тегам (по образцу
  MTZ_S deploy-dev.yml: ghcr.io/mikhailrakov/...).
- Горизонтальное масштабирование: консьюмер stateless (состояние в TaskStore), `prefetch_count=1`,
  несколько реплик безопасны благодаря идемпотентности по `task_id`.

## 6. Что НЕ делать

- НЕ считать тензор импеданса в браузере (клиент тонкий) — браузерный `phoenixImpedance.js` остаётся
  в MTZ_S для предпросмотра; эталон переносится в Go.
- НЕ дублировать логику DSP: один пакет `internal/impedance`, переиспользуется API и консьюмером
  (API может дать быструю валидацию параметров/оценку размера, но не считать).
- НЕ ломать существующий API MTZ_S (`/api/users/self/...`, `/mtz/simpeg/...`) и очередь
  `calculation_tasks` — новый код изолирован в MTZ_Phoenix.
- Не запускать `docker build/run` без явного запроса пользователя.

## 7. Порядок работ (чек-лист)

1. [x] Убрать конфликтные маркеры README, `go mod init mtz_phoenix`, `pkg/logging`.
2. [x] `internal/impedance`: порт DSP + тесты (сверено с JS-эталоном на d7: 396 строк, отличия — последний знак).
3. [x] `internal/phoenix` (TBL/CLB/CLC парсеры, нужные для legacy-масштабирования).
4. [x] `internal/impstore` (интерфейс + FileStore/S3Store), `internal/impjob` (обработка, идемпотентность).
   S3Store: `STORAGE_BACKEND=s3`, `S3_PREFIX` (по умолчанию `impedance`), ключи `<prefix>/tasks|results|uploads`,
   Create — `If-None-Match: *` (412 → ErrConflict), Update — `If-Match: <ETag>` с повтором до 5 раз,
   SaveUpload → `s3://bucket/<prefix>/uploads/<task_id>/<name>`; тесты на fake-S3 (httptest) в `internal/impstore/s3store_test.go`.
5. [x] `internal/rabbitmq` (очереди durable+DLX+retry, publish, consume с manual ack).
6. [x] `internal/api` + `cmd/api` (POST/GET/result/metrics/events).
7. [x] `cmd/consumer` (supervisor, reconnect, prefetch=1, метрики).
8. [x] Тесты (юнит + интеграционные skip без брокера + бенчмарки).
9. [x] Dockerfile, docker-compose, CI; README с env и алертами.
10. [x] `go build ./... && go vet ./... && go test ./...`; финальный отчёт (что сделано, как
    проверено, что осталось — по-русски).

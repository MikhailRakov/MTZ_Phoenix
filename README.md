# MTZ_Phoenix

Сервис преобразования временных рядов МТЗ Phoenix в тензор импеданса (Profiles.dat для AP3DMT).
Очередь RabbitMQ `impedance_queue`, отдельный консьюмер, API постановки задач и выдачи статуса/результата.

Указания по реализации и форматам — в `docs/`:
- `docs/01-phoenix-formats.md` — форматы файлов Phoenix (.TSn/.TBL/.CLB/.CLC/.FCn/EDI) и параметры обработки;
- `docs/02-impedance-dsp.md` — DSP-конвейер «временные ряды → тензор импеданса → Profiles.dat»;
- `docs/03-impedance-queue-plan.md` — архитектура очереди `impedance_queue`, API, хранилище, тесты, деплой;
- `docs/architecture.html` — наглядная HTML-схема работы сервиса (открывается в браузере без сервера: путь задачи, очереди, шаги консьюмера, DSP, хранилище, API, деплой, метрики).

## Состав

```
cmd/
  api/main.go        API-сервис (HTTP :8081): POST/GET задачи, результат, SSE, метрики
  consumer/main.go   консьюмер impedance_queue (:9090 /metrics), supervisor с реконнектом
internal/
  config/            конфигурация из переменных окружения
  impedance/         порт DSP phoenixImpedance.js: FFT, FIR, оценка тензора, Profiles.dat, архив
  phoenix/           парсеры .TBL / .CLB / .CLC, контейнеры zip/tar
  impjob/            модель сообщения/результата, обработка задачи, идемпотентность, retry/dead
  impstore/          хранилище задач/результатов: FileStore (по умолчанию) и S3Store (S3/MinIO), интерфейс Store
  s3client/          клиент S3 из AWS_* переменных (общий для входа s3:// и S3Store)
  rabbitmq/          объявление очередей (durable + DLX + TTL-retry), публикатор с confirms
  api/               HTTP-хендлеры и метрики Prometheus
pkg/logging/         logrus (как в MTZ_S)
```

## Очереди RabbitMQ

| Очередь | Назначение | Аргументы |
|---|---|---|
| `impedance_queue` | основная очередь задач | `x-dead-letter-exchange=impedance_dlx`, `x-dead-letter-routing-key=impedance_failed` |
| `impedance_retry` | отложенный повтор (TTL = `Expiration` сообщения) | `x-dead-letter-exchange=""`, `x-dead-letter-routing-key=impedance_queue` |
| `impedance_dead` | задачи, исчерпавшие попытки | — (привязана к `impedance_dlx` по ключу `impedance_failed`) |

Обменник событий `impedance_events` (topic), ключ `task.<status>` — `pending|processing|retry|done|failed`.
Все очереди `durable=true`, сообщения `delivery_mode=2`, `ContentType=application/json`, `MessageId=task_id`.

Сообщение очереди:

```json
{
  "task_id": "6f1c...",
  "input_path": "/data/uploads/6f1c.../archive.zip",
  "params": {
    "sampling_rate": 150.0,
    "notch_freq": 50.0,
    "segment_length": 4096,
    "robust_method": "mahalanobis",
    "overlap": 0.5,
    "rotation": 0.0,
    "stations": ["1332813B"],
    "header": "Phoenix MT data processed in MTZ_Phoenix"
  },
  "callback_url": "https://api.example.com/api/impedance/tasks/6f1c.../complete"
}
```

`input_path` — локальный путь/`file://` к файлу (zip/tar/single) или каталогу с файлами Phoenix
(каталог упаковывается в zip на лету). `params` необязательны; `sampling_rate=0` → 150 Гц.
`segment_length` — степень двойки ≥ 16 или 0 (авто); `overlap` ∈ [0, 0.95];
`robust_method` ∈ `none|ols|mahalanobis`; `rotation` ∈ [-360, 360].

## API (`cmd/api`, по умолчанию `:8081`)

| Метод | Путь | Описание |
|---|---|---|
| POST | `/api/impedance/tasks` | создать задачу. JSON `{task_id?, input_path, params, callback_url}` или `multipart/form-data`: поле `file` (или `archive`) + поля `params` (JSON), `sampling_rate`, `notch_freq`, `segment_length`, `robust_method`, `rotation`, `overlap`, `task_id`. Ответ 201 `{task_id, status:"pending"}`; повторный POST с тем же `task_id` для done/failed — 200 (идемпотентно); 503 при недоступности брокера (задача остаётся pending) |
| GET | `/api/impedance/tasks/{task_id}` | статус `{task_id, status, attempts, error, result_summary, created_at, updated_at, completed_at}` |
| GET | `/api/impedance/tasks/{task_id}/result` | результат JSON (тензоры станций, `profiles_dat`, диагностика); `?format=profiles` — текстом `Profiles.dat`; 409, если не готово/failed |
| POST | `/api/impedance/tasks/{task_id}/complete` | callback `{status:"done|failed", error?, summary?, result_key?}`; при `CALLBACK_SECRET` нужен заголовок `X-Callback-Secret` |
| GET | `/api/impedance/tasks/{task_id}/events` | SSE: событие `status` с JSON задачи при старте и сменах статуса, закрывается на done/failed |
| GET | `/healthz` | проверка живости |
| GET | `/api/impedance/metrics` | метрики Prometheus |

Пример:

```bash
curl -s -XPOST localhost:8081/api/impedance/tasks \
  -F file=@d7.zip -F sampling_rate=150 -F task_id=demo-1
curl -s localhost:8081/api/impedance/tasks/demo-1
curl -s 'localhost:8081/api/impedance/tasks/demo-1/result?format=profiles'
curl -N localhost:8081/api/impedance/tasks/demo-1/events
```

## Консьюмер (`cmd/consumer`)

- `prefetch_count=1`, ручной ack, `CONSUMER_NAME` в логах; переподключение 5→60 с.
- Идемпотентность по `task_id`: `done` → ack без пересчёта; свежий `processing` (< `PROCESSING_TTL`) →
  ack (задачу обрабатывает другой воркер); `pending`/`failed`/устаревший `processing` → обработка.
  Статус занимается атомарно (read-modify-write под блокировкой задачи), поэтому несколько реплик безопасны.
- Вход `input_path`: `s3://bucket/key` читается из S3-совместимого хранилища (те же `AWS_*` переменные, что в MTZ_S;
  отсутствующий объект/бакет/сеть — временная ошибка → retry, `AccessDenied`/`InvalidAccessKeyId` — постоянная),
  иначе локальный путь/`file://` (каталог упаковывается в zip на лету). Если `s3://` приходит при ненастроенном S3 —
  постоянная ошибка с понятным текстом (API отклоняет такой POST сразу с 400).
- Временная ошибка (вход не найден, ошибка диска/сети) → сообщение с `attempt+1` уходит в
  `impedance_retry` с TTL из `RETRY_DELAYS` (5s, 15s, 45s, 2m, 5m), затем возвращается в `impedance_queue`;
  после `MAX_RETRIES` попыток → `impedance_dead`, статус задачи `failed`.
- Постоянная ошибка (некорректный вход/формат/нет станций/ошибка параметров) → ack, статус `failed`
  с текстом ошибки (`permanent_error=true`), без повторов.
- Успех → результат `results/<task_id>.json`, статус `done`, `result_summary`; при `callback_url` —
  HTTP POST с JSON `{"task_id","status"}` (таймаут 10 с; при `CALLBACK_SECRET` — заголовок
  `X-Callback-Secret`; ошибка доставки логируется, но задачу не отменяет).
- Метрики Prometheus на `METRICS_ADDR` (`:9090`): `impedance_tasks_created_total`, `impedance_tasks_done_total`,
  `impedance_tasks_failed_total`, `impedance_tasks_retried_total`, `impedance_tasks_dead_total`,
  `impedance_consumer_messages_total` (получено сообщений; `rate(...)` — скорость потребления),
  `impedance_consumer_processing_seconds` (histogram), `impedance_queue_messages{queue}`, `impedance_queue_consumers{queue}`,
  `impedance_queue_unacked{queue}` (сообщения, взятые консьюмером и ожидающие ack; обновляется сразу при
  получении/подтверждении доставки, QueueInspect раз в 15 с обновляет messages/consumers).

## Конфигурация (env)

| Переменная | По умолчанию | Описание |
|---|---|---|
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` | адрес брокера |
| `RABBITMQ_QUEUE` | `impedance_queue` | имя основной очереди (должно совпадать с объявленной) |
| `API_ADDR` | `:8081` | адрес API-сервиса |
| `METRICS_ADDR` | `:9090` | адрес метрик консьюмера |
| `STORAGE_BACKEND` | `file` | `file` (локальное хранилище `STORAGE_DIR`) или `s3` (объектное хранилище: общий бакет для API/консьюмера, `Create`/`Update` — условные запросы `If-None-Match`/`If-Match`) |
| `STORAGE_DIR` | `./data` | корень файлового хранилища (`tasks/`, `results/`, `uploads/`) |
| `S3_PREFIX` | `impedance` | корневой префикс ключей в бакете при `STORAGE_BACKEND=s3` (`<prefix>/tasks/<id>.json`, `<prefix>/results/<id>.json`, `<prefix>/uploads/<id>/<file>`) |
| `UPLOAD_DIR` | `<STORAGE_DIR>/uploads` | куда API сохраняет загруженные файлы (файловый backend) |
| `MAX_UPLOAD_MB` | `512` | лимит загрузки (multipart) |
| `MAX_RETRIES` | `5` | число попыток до DLQ |
| `RETRY_DELAYS` | `5s,15s,45s,2m,5m` | TTL-задержки retry |
| `CONSUMER_PREFETCH` | `1` | prefetch_count (1 — честное распределение и защита памяти) |
| `PROCESSING_TTL` | `5m` | «свежесть» processing другого воркера |
| `CONSUMER_NAME` | `impedance-consumer` | имя консьюмера |
| `CALLBACK_SECRET` | — | секрет для `X-Callback-Secret` в `/complete` |
| `LOG_LEVEL` | `info` | `debug|info|warn|error` |
| `AWS_S3_ENDPOINT` | — | endpoint S3-совместимого хранилища (например `https://s3.selectel.ru`); без него `s3://`-входы отклоняются с 400 |
| `AWS_S3_REGION` | `us-east-1` | регион S3 |
| `AWS_S3_BUCKET_NAME` | — | бакет по умолчанию для `s3:///key` |
| `AWS_ACCESS_KEY_ID` | — | ключ доступа S3 (static credentials) |
| `AWS_SECRET_ACCESS_KEY` | — | секретный ключ S3 |
| `AWS_S3_PATH_STYLE` | — | `1`/`true` — path-style адресация (MinIO, некоторые S3-совместимые хранилища) |

Хранилище выбирается `STORAGE_BACKEND`: по умолчанию **общий** `STORAGE_DIR` для API и консьюмера
(файловое хранилище; в docker-compose — том `phoenix_data`), либо **S3** (`STORAGE_BACKEND=s3`) — тогда задачи,
результаты и multipart-загрузки лежат в бакете `AWS_S3_BUCKET_NAME` под префиксом `S3_PREFIX`, что позволяет
запускать несколько экземпляров API/консьюмера без общего диска. В S3-режиме загрузка через API сохраняется как
`<prefix>/uploads/<task_id>/<file>` и консьюмер читает её по `input_path` вида `s3://bucket/<prefix>/uploads/...`;
результат получает ключ `s3://bucket/<prefix>/results/<task_id>.json`. Замена на PostgreSQL — реализация
интерфейса `impstore.Store` и ветка в `impstore.NewStore`.

## Тесты и бенчмарки

```bash
go build ./... && go vet ./... && go test ./...
# интеграция с брокером (docker compose up -d rabbitmq):
TEST_RABBITMQ_URL=amqp://guest:guest@localhost:5672/ go test ./internal/rabbitmq/ -run Integration -v
# бенчмарки DSP:
go test ./internal/impedance/ -bench . -benchmem
```

- `internal/impedance` — юнит-тесты DSP/форматов/масштабирования/архива (порт `phoenixImpedance.test.js`)
  + тест на реальных данных d7 (пропускается, если рядом нет `MTZ_S/MT_data_C_flash/d/d7`):
  3 станции × 33 периода × 4 компоненты = 396 строк `Profiles.dat`.
- `internal/phoenix` — парсеры `.TBL/.CLB/.CLC` на реальных файлах.
- `internal/impjob` — успех/идемпотентность/свежий processing/постоянная и временная ошибки/DLQ/фильтр станций/callback.
- `internal/impstore` — CRUD, валидация id, конкурентные Update, сохранение результата.
- `internal/api` — httptest: JSON/multipart POST, валидация, идемпотентность, 503, результат/`?format=profiles`,
  callback-секрет, SSE, метрики, CORS.
- `internal/rabbitmq` — аргументы очередей; интеграционный тест при `TEST_RABBITMQ_URL`.
- Бенчмарки (замер на CPU 2.1 ГГц, 1x):
  `BenchmarkEstimateImpedance_690k` ≈ 180 мс, `BenchmarkEstimateImpedance_2400Hz` (60 с) ≈ 30 мс,
  `BenchmarkFFT4096` ≈ 81 мкс, `BenchmarkBuildPhoenixProfilesDat` (10 станций × 40 периодов) ≈ 2.6 мс.
  Оценка: один консьюмер (prefetch=1) обрабатывает архив среднего размера за секунды; для потока задач
  масштабируйте реплики консьюмера.

## Развёртывание

```bash
docker compose up -d --build          # rabbitmq + api + consumer
docker compose up -d --scale consumer=3
docker compose logs -f consumer
```

Образ `Dockerfile` — multi-stage `golang:1.24-alpine` → `alpine:3.19`, статические бинарники
`/app/api` и `/app/consumer`, non-root `appuser`, `CGO_ENABLED=0`.
CI: `.github/workflows/ci.yml` — `go build/vet/test`, интеграционный job с RabbitMQ (сервис), сборка образа.

### Деплой на GitHub Actions (self-hosted раннер `mtz_phoenix_runner`)

`.github/workflows/deploy.yml` (push в `main` или ручной запуск) собирает образ
`ghcr.io/mikhailrakov/mtz_phoenix/mtz-phoenix` на `ubuntu-latest` и деплоит на self-hosted раннер:
создаёт `~/mtz-phoenix/.env` из GitHub Secrets (те же ключи, что в MTZ_MSQ: `RABBITMQ_URL`,
`AWS_S3_ENDPOINT`, `AWS_S3_REGION`, `AWS_S3_BUCKET_NAME`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`),
поднимает `mtz-phoenix-consumer` (`/app/consumer`, порт метрик `:9091`) и `mtz-phoenix-api`
(`/app/api`, порт `:8082`), оба с `--network host --restart unless-stopped`. Подключение к RabbitMQ и S3 —
только из секретов репозитория, в коде и `.env`-файлах репозитория их нет.

- Секреты: `Settings → Secrets and variables → Actions → Repository secrets` (имена как в MTZ_MSQ).
- Раннер: в репозитории зарегистрирован раннер `mtz_phoenix_runner`; workflow использует
  `runs-on: self-hosted` (имя раннера не является меткой). Если раннеров на репозитории несколько —
  добавьте метку `mtz_phoenix_runner` (`Settings → Actions → Runners → Edit labels`) и замените на
  `runs-on: [self-hosted, mtz_phoenix_runner]`.
- Порты: `mtz-server-dev` из MTZ_S занимает `:8081` на том же хосте, поэтому по умолчанию API — `:8082`,
  метрики — `:9091`; переопределяются переменными репозитория `PHOENIX_API_ADDR` / `PHOENIX_METRICS_ADDR`
  (`Settings → Secrets and variables → Actions → Variables`).
- Хранилище в деплое — S3 (`STORAGE_BACKEND=s3`, `S3_PREFIX=impedance`): задачи, загрузки и результаты
  в общем бакете, поэтому API и консьюмер не зависят от локального диска раннера.

## Алерты и эксплуатация

- Растущая очередь: `impedance_queue_messages{queue="impedance_queue"}` > 100 в течение 5 минут +
  `impedance_queue_consumers{queue="impedance_queue"} == 0` → консьюмер не работает/не успевает.
- Рост `impedance_tasks_dead_total` / сообщения в `impedance_dead` → ручной разбор (сообщения хранят
  `task_id`, `input_path`, `attempt`; статус задачи — `failed` с текстом ошибки).
- `impedance_tasks_failed_total` растёт скачком, а очередь пуста → массовые постоянные ошибки входных данных
  (формат/координаты/нет станций): смотреть `error` в `GET /tasks/{id}` и логи консьюмера.
- `impedance_consumer_processing_seconds` p95 > 60 с → уменьшить `segment_length`/обрезать вход или
  добавить реплики консьюмера (API и консьюмер stateless, состояние в `STORAGE_DIR`).
- `consumer_timeout` брокера: по умолчанию RabbitMQ требует ack за 30 минут; обработка обычно
  секунды-минуты, но при очень больших архивах увеличьте `consumer_timeout` или уменьшайте вход.

## Ссылки

- План и чек-лист: `docs/03-impedance-queue-plan.md`.
- Форматы Phoenix: `docs/01-phoenix-formats.md`; DSP: `docs/02-impedance-dsp.md`.

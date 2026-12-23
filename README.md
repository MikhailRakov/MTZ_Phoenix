# MTZ_Phoenix

Преобразование сырых данных МТЗ Phoenix в тензор импеданса (`Profiles.dat` для AP3DMT).

Основной режим `cmd/consumer` — RabbitMQ-консьюмер очереди `phoenix_conversion_tasks`:
получает задачу, читает архив и необязательные метаданные из S3, запускает DSP-конвейер,
публикует `Profiles.dat` в результаты решения и обновляет `status.json`.
Старый автономный CLI сохранён и запускается без флага `-queue`.

Указания по форматам и DSP:

- `docs/01-phoenix-formats.md` — файлы Phoenix (`.TSn/.TBL/.CLB/.CLC`) и параметры обработки;
- `docs/02-impedance-dsp.md` — DSP-конвейер «временные ряды → тензор импеданса → Profiles.dat».

## Состав

```text
cmd/
  consumer/main.go     RabbitMQ-консьюмер (-queue) и автономный CLI
internal/
  consumer/            очередь, сообщение, S3-хранилище, status.json, ретраи
  impedance/           FFT, оценка тензора импеданса и формат Profiles.dat
  phoenix/             парсеры .TBL / .CLB / .CLC, контейнеры zip/tar
  impjob/              параметры, загрузка входа (локально/S3), преобразование
  s3client/            S3-клиент из общих AWS_* переменных
pkg/logging/           logrus
```

## Режим очереди

```bash
go run ./cmd/consumer -queue
```

`MTZ_S` публикует в `phoenix_conversion_tasks` сообщение:

```json
{
  "user_id": "uid",
  "solution_id": "sid",
  "s3_file_key": "users/uid/solutions/sid/raw/station.zip",
  "metadata_key": "users/uid/solutions/sid/raw/station_metadata.json",
  "task_id": "task-id",
  "timestamp": 1760000000
}
```

Поля `metadata_key`, `params` и `timestamp` необязательны. `params` имеет структуру
`impjob.Params` и позволяет переопределить параметры DSP. Если `station_metadata.json`
содержит отредактированные координаты и `stationId`, консьюмер передаёт их в DSP как
`coordinate_overrides`; отсутствие объекта метаданных не является фатальной ошибкой.

Порядок обработки:

1. Проверка сообщения и принадлежности S3-ключей каталогу `users/{uid}/solutions/{sid}/`.
2. Проверка дедупликации: если `status.json` уже `completed` с тем же `task_id` и результат
   существует, сообщение подтверждается без пересчёта.
3. Загрузка `metadata_key` (если задан) и архива по `s3_file_key`.
4. DSP-преобразование Phoenix → `Profiles.dat`.
5. Загрузка результата в `users/{uid}/solutions/{sid}/results/Profiles.dat`.
6. Запись `completed` в `users/{uid}/solutions/{sid}/status.json` и RabbitMQ ACK.

Во время обработки консьюмер обновляет стадии `validating`, `downloading`, `converting`,
`uploading` и раз в 30 секунд перезаписывает `updated_at`. Постоянные ошибки данных
завершаются `status: failed` и ACK. Временная ошибка первой доставки возвращается в
очередь через `PHOENIX_RETRY_DELAY` (по умолчанию `60s`); повторная временная ошибка
фиксируется как `failed` и подтверждается, чтобы сообщение не зациклилось.

При обрыве RabbitMQ консьюмер переподключается с backoff от 5 до 60 секунд и идемпотентно
объявляет durable-очередь `phoenix_conversion_tasks`.

Как и для `MTZ_MSQ`, на стороне RabbitMQ `consumer_timeout` должен быть больше времени
обработки большого Phoenix-архива: иначе брокер закроет канал с неподтверждённым сообщением.

### Переменные окружения

Обязательные:

- `RABBITMQ_URL` — адрес RabbitMQ;
- `AWS_S3_ENDPOINT`, `AWS_S3_BUCKET_NAME`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`.

Дополнительные:

- `RABBITMQ_QUEUE` — очередь, по умолчанию `phoenix_conversion_tasks`;
- `AWS_S3_REGION` — регион S3, по умолчанию `us-east-1`;
- `AWS_S3_PATH_STYLE` — `1`/`true` для path-style (MinIO и совместимые хранилища);
- `CONSUMER_NAME` — имя consumer, по умолчанию `mtz-phoenix-consumer`;
- `CONSUMER_PREFETCH` — prefetch RabbitMQ, по умолчанию `1`;
- `PHOENIX_RETRY_DELAY` — задержка перед повторной доставкой, например `60s`.

Запуск в Docker:

```bash
docker build -t mtz-phoenix .
docker run --rm --env-file .env mtz-phoenix
```

Образ по умолчанию запускает `/app/consumer -queue`.

## Автономный CLI

Без `-queue` программа работает как локальная утилита:

```bash
go run ./cmd/consumer -input ./d7 -output Profiles.dat
go run ./cmd/consumer -input ./d7.zip
go run ./cmd/consumer -input s3://bucket/raw/station.zip -output /tmp/Profiles.dat
go run ./cmd/consumer -input ./d7 -params params.json -stations 1332813A,1332813B
```

Флаги:

- `-input` — каталог, zip/tar-архив, файл `.TBL/.TSn` или `s3://bucket/key`
  (можно несколько раз или через запятую; при отсутствии — `PHOENIX_INPUT` / `PHOENIX_INPUTS`);
- `-output` — файл `Profiles.dat` (для нескольких входов — каталог); при отсутствии — `PHOENIX_OUTPUT`
  или путь рядом с входом;
- `-params` — JSON-файл параметров (`impjob.Params`);
- `-stations`, `-segment-length`, `-overlap`, `-rotation`, `-header` — параметры DSP;
- `-queue` — запустить RabbitMQ-консьюмер (несовместим с `-input`).

Пример `params.json`:

```json
{
  "segment_length": 4096,
  "overlap": 0.5,
  "rotation": 0.0,
  "stations": ["1332813B"],
  "header": "Phoenix MT data processed in MTZ_Phoenix"
}
```

`segment_length` — степень двойки ≥ 16 или 0 (авто); `overlap` ∈ [0, 0.95];
`rotation` ∈ [-360, 360]. Локальный каталог перед обработкой упаковывается в zip.

## Тесты и бенчмарки

```bash
go build ./...
go vet ./...
go test ./... -count=1
go test ./internal/impedance/ -bench . -benchmem
```

Тесты `internal/consumer` покрывают контракт сообщения, S3-пути, метаданные, статусы,
дедупликацию, ACK/NACK и классификацию ошибок. Тесты DSP/форматов используют реальные
материалы, когда они доступны локально.

CI: `.github/workflows/ci.yml` — `go build/vet/test` и сборка Docker-образа.

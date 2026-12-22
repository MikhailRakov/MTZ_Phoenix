# MTZ_Phoenix

Преобразование временных рядов МТЗ Phoenix в тензор импеданса (Profiles.dat для AP3DMT).
Автономная утилита `cmd/consumer`: берёт вход Phoenix (каталог, архив или файл, либо `s3://bucket/key`),
прогоняет DSP-конвейер и записывает `Profiles.dat`. Очередь RabbitMQ и API для работы не нужны.

Указания по форматам и DSP — в `docs/`:
- `docs/01-phoenix-formats.md` — форматы файлов Phoenix (.TSn/.TBL/.CLB/.CLC/.FCn/EDI) и параметры обработки;
- `docs/02-impedance-dsp.md` — DSP-конвейер «временные ряды → тензор импеданса → Profiles.dat».

## Состав

```
cmd/
  consumer/main.go   CLI: вход Phoenix → Profiles.dat
internal/
  impedance/         порт DSP phoenixImpedance.js: FFT, FIR, оценка тензора, Profiles.dat, архив
  phoenix/           парсеры .TBL / .CLB / .CLC, контейнеры zip/tar
  impjob/            параметры, загрузка входа (локально/S3), преобразование в Result
  s3client/          клиент S3 из AWS_* переменных (вход s3://bucket/key)
pkg/logging/         logrus (как в MTZ_S)
```

## Использование

```bash
go run ./cmd/consumer -input ./d7 -output Profiles.dat
go run ./cmd/consumer -input ./d7.zip
go run ./cmd/consumer -input s3://bucket/raw/station.zip -output /tmp/Profiles.dat
go run ./cmd/consumer -input ./d7 -params params.json -stations 1332813A,1332813B
```

Флаги:
- `-input` — вход Phoenix: каталог, zip/tar-архив, файл `.TBL/.TSn` или `s3://bucket/key`
  (можно несколько раз или через запятую; при отсутствии — `PHOENIX_INPUT` / `PHOENIX_INPUTS`);
- `-output` — файл `Profiles.dat` (для нескольких входов — каталог); при отсутствии — `PHOENIX_OUTPUT`
  или путь рядом с входом;
- `-params` — JSON-файл параметров (структура `impjob.Params`);
- `-stations`, `-segment-length`, `-overlap`, `-rotation`, `-header` — отдельные параметры обработки.

Параметры (`params.json`):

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
`rotation` ∈ [-360, 360].

Вход `s3://bucket/key` читается из S3-совместимого хранилища (`AWS_S3_ENDPOINT`, `AWS_S3_REGION`,
`AWS_S3_BUCKET_NAME`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_S3_PATH_STYLE` — те же имена,
что в MTZ_S). Локальный путь может быть каталогом — он упаковывается в zip на лету.

## Тесты и бенчмарки

```bash
go build ./... && go vet ./... && go test ./...
go test ./internal/impedance/ -bench . -benchmem
```

- `internal/impedance` — юнит-тесты DSP/форматов/масштабирования/архива (порт `phoenixImpedance.test.js`)
  + тест на реальных данных d7 (пропускается, если рядом нет `MTZ_S/MT_data_C_flash/d/d7`):
  3 станции × 33 периода × 4 компоненты = 396 строк `Profiles.dat`.
- `internal/phoenix` — парсеры `.TBL/.CLB/.CLC` на реальных файлах.
- `internal/impjob` — параметры, преобразование успех/фильтр станций/координаты/постоянная ошибка.
- `internal/s3client` — построение клиента S3.
- Бенчмарки (замер на CPU 2.1 ГГц, 1x):
  `BenchmarkEstimateImpedance_690k` ≈ 180 мс, `BenchmarkEstimateImpedance_2400Hz` (60 с) ≈ 30 мс,
  `BenchmarkFFT4096` ≈ 81 мкс, `BenchmarkBuildPhoenixProfilesDat` (10 станций × 40 периодов) ≈ 2.6 мс.

## Сборка и Docker

```bash
docker build -t mtz-phoenix .
docker run --rm -v "$PWD/data:/data" mtz-phoenix -input /data/d7 -output /data/Profiles.dat
```

Образ `Dockerfile` — multi-stage `golang:1.24-alpine` → `alpine:3.19`, статический бинарник
`/app/consumer`, non-root `appuser`, `CGO_ENABLED=0`.
CI: `.github/workflows/ci.yml` — `go build/vet/test`, сборка образа.

## Ссылки

- Форматы Phoenix: `docs/01-phoenix-formats.md`; DSP: `docs/02-impedance-dsp.md`.

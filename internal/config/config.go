// Package config — конфигурация сервисов MTZ_Phoenix (API и консьюмер) из
// переменных окружения. Все значения имеют безопасные значения по умолчанию,
// чтобы `go run ./cmd/api` и `go run ./cmd/consumer` работали локально.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"mtz_phoenix/internal/s3client"
)

// Config — параметры обоих сервисов (API и consumer). Каждый сервис читает
// только нужные ему поля.
type Config struct {
	// RabbitMQ
	RabbitMQURL   string
	RabbitMQQueue string // основная очередь задач (по умолчанию impedance_queue)

	// HTTP
	APIAddr     string // адрес API-сервиса (cmd/api)
	MetricsAddr string // адрес /metrics консьюмера (cmd/consumer)

	// Хранилище
	StorageBackend string // file (по умолчанию) | s3
	StorageDir     string // корень файлового хранилища: tasks/ uploads/ results/
	UploadDir      string // куда сохраняются загруженные через API файлы (по умолчанию StorageDir/uploads)
	MaxUploadMB    int64  // лимит размера загрузки
	S3Prefix       string // корневой префикс ключей в бакете при STORAGE_BACKEND=s3 (по умолчанию impedance)

	// Обработка
	MaxRetries     int             // сколько раз повторять временно упавшую задачу
	RetryDelays    []time.Duration // задержки TTL-retry-очереди: 5s, 15s, 45s, 2m, 5m
	Prefetch       int             // prefetch_count консьюмера
	ProcessingTTL  time.Duration   // «свежий» processing: другой воркер не трогает задачу
	ConsumerName   string          // имя консьюмера в логах
	CallbackSecret string          // если задан — проверяется заголовок X-Callback-Secret

	// Логи
	LogLevel string

	// S3 (input_path вида s3://bucket/key); имена переменных как в MTZ_S
	S3Endpoint  string // AWS_S3_ENDPOINT
	S3Region    string // AWS_S3_REGION
	S3Bucket    string // AWS_S3_BUCKET_NAME — бакет по умолчанию для s3:///key
	S3AccessKey string // AWS_ACCESS_KEY_ID
	S3SecretKey string // AWS_SECRET_ACCESS_KEY
	S3PathStyle bool   // AWS_S3_PATH_STYLE=1 — path-style адресация (MinIO)
}

// defaultConfig — значения по умолчанию.
func defaultConfig() Config {
	return Config{
		RabbitMQURL:    "amqp://guest:guest@localhost:5672/",
		RabbitMQQueue:  "impedance_queue",
		APIAddr:        ":8081",
		MetricsAddr:    ":9090",
		StorageBackend: "file",
		StorageDir:     "./data",
		MaxUploadMB:    512,
		MaxRetries:     5,
		RetryDelays:    []time.Duration{5 * time.Second, 15 * time.Second, 45 * time.Second, 2 * time.Minute, 5 * time.Minute},
		Prefetch:       1,
		ProcessingTTL:  5 * time.Minute,
		ConsumerName:   "impedance-consumer",
		LogLevel:       "info",
	}
}

// unquoteEnv снимает пробелы и одну пару окружающих кавычек ("..." или '...').
// Нужно, потому что `docker run --env-file` (в отличие от docker compose)
// НЕ снимает кавычки со значений: секрет, сохранённый в GitHub как
// RABBITMQ_URL="amqp://...", попадает в процесс буквально вместе с кавычками.
// Без этого amqp.Dial падает: first path segment in URL cannot contain colon.
func unquoteEnv(v string) string {
	v = strings.TrimSpace(v)
	if len(v) >= 2 {
		first, last := v[0], v[len(v)-1]
		if (first == '"' && last == '"') || (first == '\'' && last == '\'') {
			v = strings.TrimSpace(v[1 : len(v)-1])
		}
	}
	return v
}

// Load читает конфигурацию из окружения процесса.
func Load() Config { return Parse(os.Getenv) }

// Parse строит конфигурацию из переданной функции окружения (удобно для тестов).
func Parse(getenv func(string) string) Config {
	c := defaultConfig()
	env := func(key string) string { return unquoteEnv(getenv(key)) }

	if v := env("RABBITMQ_URL"); v != "" {
		c.RabbitMQURL = v
	}
	if v := env("RABBITMQ_QUEUE"); v != "" {
		c.RabbitMQQueue = v
	}
	if v := env("API_ADDR"); v != "" {
		c.APIAddr = v
	}
	if v := env("METRICS_ADDR"); v != "" {
		c.MetricsAddr = v
	}
	if v := env("STORAGE_BACKEND"); v != "" {
		c.StorageBackend = v
	}
	if v := env("STORAGE_DIR"); v != "" {
		c.StorageDir = v
	}
	if v := env("S3_PREFIX"); v != "" {
		c.S3Prefix = v
	}
	c.UploadDir = c.StorageDir + "/uploads"
	if v := env("UPLOAD_DIR"); v != "" {
		c.UploadDir = v
	}
	if v := env("MAX_UPLOAD_MB"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			c.MaxUploadMB = n
		}
	}
	if v := env("MAX_RETRIES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			c.MaxRetries = n
		}
	}
	if v := env("RETRY_DELAYS"); v != "" {
		if ds, err := ParseDelays(v); err == nil && len(ds) > 0 {
			c.RetryDelays = ds
		}
	}
	if v := env("CONSUMER_PREFETCH"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			c.Prefetch = n
		}
	}
	if v := env("PROCESSING_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			c.ProcessingTTL = d
		}
	}
	if v := env("CONSUMER_NAME"); v != "" {
		c.ConsumerName = v
	}
	if v := env("CALLBACK_SECRET"); v != "" {
		c.CallbackSecret = v
	}
	if v := env("LOG_LEVEL"); v != "" {
		c.LogLevel = v
	}
	// S3: те же имена, что в MTZ_S, чтобы использовать общий .env.
	c.S3Endpoint = env("AWS_S3_ENDPOINT")
	c.S3Region = env("AWS_S3_REGION")
	c.S3Bucket = env("AWS_S3_BUCKET_NAME")
	c.S3AccessKey = env("AWS_ACCESS_KEY_ID")
	c.S3SecretKey = env("AWS_SECRET_ACCESS_KEY")
	if v := env("AWS_S3_PATH_STYLE"); v == "1" || strings.EqualFold(v, "true") {
		c.S3PathStyle = true
	}
	return c
}

// S3Enabled — заданы ли endpoint и ключи доступа к S3.
func (c Config) S3Enabled() bool {
	return c.S3Endpoint != "" && c.S3AccessKey != "" && c.S3SecretKey != ""
}

// S3Config — параметры S3 для клиента/хранилища.
func (c Config) S3Config() s3client.Config {
	return s3client.Config{
		Endpoint: c.S3Endpoint, Region: c.S3Region, Bucket: c.S3Bucket,
		AccessKey: c.S3AccessKey, SecretKey: c.S3SecretKey, UsePathStyle: c.S3PathStyle,
	}
}

// ParseDelays разбирает список задержек вида "5s,15s,45s,2m,5m".
func ParseDelays(s string) ([]time.Duration, error) {
	parts := strings.Split(s, ",")
	out := make([]time.Duration, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		d, err := time.ParseDuration(p)
		if err != nil {
			return nil, fmt.Errorf("некорректная задержка %q: %w", p, err)
		}
		if d < 0 {
			return nil, fmt.Errorf("отрицательная задержка %q", p)
		}
		out = append(out, d)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("пустой список задержек")
	}
	return out, nil
}

// RetryDelay возвращает задержку для попытки retryIndex (0-based);
// если попыток больше, чем задержек — берётся последняя.
func (c Config) RetryDelay(retryIndex int) time.Duration {
	if len(c.RetryDelays) == 0 {
		return 0
	}
	if retryIndex < 0 {
		retryIndex = 0
	}
	if retryIndex >= len(c.RetryDelays) {
		retryIndex = len(c.RetryDelays) - 1
	}
	return c.RetryDelays[retryIndex]
}

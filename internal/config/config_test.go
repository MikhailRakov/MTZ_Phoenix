package config

import (
	"testing"
	"time"
)

func TestParseDefaults(t *testing.T) {
	c := Parse(func(string) string { return "" })
	if c.RabbitMQURL != "amqp://guest:guest@localhost:5672/" || c.RabbitMQQueue != "impedance_queue" {
		t.Fatalf("RabbitMQ: %q %q", c.RabbitMQURL, c.RabbitMQQueue)
	}
	if c.APIAddr != ":8081" || c.MetricsAddr != ":9090" {
		t.Fatalf("адреса: %q %q", c.APIAddr, c.MetricsAddr)
	}
	if c.StorageDir != "./data" || c.UploadDir != "./data/uploads" {
		t.Fatalf("хранилище: %q %q", c.StorageDir, c.UploadDir)
	}
	if c.MaxUploadMB != 512 || c.MaxRetries != 5 || c.Prefetch != 1 || c.ProcessingTTL != 5*time.Minute {
		t.Fatalf("обработка: %+v", c)
	}
	wantDelays := []time.Duration{5 * time.Second, 15 * time.Second, 45 * time.Second, 2 * time.Minute, 5 * time.Minute}
	if len(c.RetryDelays) != len(wantDelays) {
		t.Fatalf("задержки: %v", c.RetryDelays)
	}
	for i := range wantDelays {
		if c.RetryDelays[i] != wantDelays[i] {
			t.Errorf("задержка[%d]=%v, ожидалось %v", i, c.RetryDelays[i], wantDelays[i])
		}
	}
}

func TestParseEnvOverrides(t *testing.T) {
	env := map[string]string{
		"RABBITMQ_URL":      "amqp://u:p@broker:5672/vhost",
		"RABBITMQ_QUEUE":    "my_queue",
		"API_ADDR":          ":9999",
		"METRICS_ADDR":      ":9998",
		"STORAGE_DIR":       "/var/mtz",
		"UPLOAD_DIR":        "/var/mtz/up",
		"MAX_UPLOAD_MB":     "10",
		"MAX_RETRIES":       "2",
		"RETRY_DELAYS":      "1s, 2s, 3s",
		"CONSUMER_PREFETCH": "4",
		"PROCESSING_TTL":    "90s",
		"CONSUMER_NAME":     "c1",
		"CALLBACK_SECRET":   "sec",
		"LOG_LEVEL":         "debug",
	}
	c := Parse(func(k string) string { return env[k] })
	if c.RabbitMQURL != "amqp://u:p@broker:5672/vhost" || c.RabbitMQQueue != "my_queue" {
		t.Errorf("RabbitMQ: %q %q", c.RabbitMQURL, c.RabbitMQQueue)
	}
	if c.APIAddr != ":9999" || c.MetricsAddr != ":9998" {
		t.Errorf("адреса: %q %q", c.APIAddr, c.MetricsAddr)
	}
	if c.StorageDir != "/var/mtz" || c.UploadDir != "/var/mtz/up" {
		t.Errorf("хранилище: %q %q", c.StorageDir, c.UploadDir)
	}
	if c.MaxUploadMB != 10 || c.MaxRetries != 2 || c.Prefetch != 4 || c.ProcessingTTL != 90*time.Second {
		t.Errorf("обработка: %+v", c)
	}
	if len(c.RetryDelays) != 3 || c.RetryDelays[2] != 3*time.Second {
		t.Errorf("задержки: %v", c.RetryDelays)
	}
	if c.ConsumerName != "c1" || c.CallbackSecret != "sec" || c.LogLevel != "debug" {
		t.Errorf("прочее: %+v", c)
	}
}

func TestParseInvalidValuesIgnored(t *testing.T) {
	env := map[string]string{
		"MAX_UPLOAD_MB":     "-1",
		"MAX_RETRIES":       "abc",
		"RETRY_DELAYS":      "плохо",
		"CONSUMER_PREFETCH": "0",
		"PROCESSING_TTL":    "-5s",
	}
	c := Parse(func(k string) string { return env[k] })
	if c.MaxUploadMB != 512 || c.MaxRetries != 5 || c.Prefetch != 1 || c.ProcessingTTL != 5*time.Minute {
		t.Errorf("некорректные значения изменили дефолты: %+v", c)
	}
	if len(c.RetryDelays) != 5 {
		t.Errorf("задержки: %v", c.RetryDelays)
	}
}

func TestParseDelays(t *testing.T) {
	cases := []struct {
		in   string
		want int
		err  bool
	}{
		{"5s,15s,45s,2m,5m", 5, false},
		{" 1s , 2s ", 2, false},
		{"", 0, true},
		{"5s,-1s", 0, true},
		{"abc", 0, true},
	}
	for _, c := range cases {
		got, err := ParseDelays(c.in)
		if (err != nil) != c.err {
			t.Errorf("ParseDelays(%q): err=%v, ожидалось err=%v", c.in, err, c.err)
		}
		if !c.err && len(got) != c.want {
			t.Errorf("ParseDelays(%q): %v, ожидалось %d значений", c.in, got, c.want)
		}
	}
}

func TestRetryDelayIndexing(t *testing.T) {
	c := Parse(func(string) string { return "" })
	if got := c.RetryDelay(0); got != 5*time.Second {
		t.Errorf("RetryDelay(0) = %v", got)
	}
	if got := c.RetryDelay(4); got != 5*time.Minute {
		t.Errorf("RetryDelay(4) = %v", got)
	}
	if got := c.RetryDelay(100); got != 5*time.Minute {
		t.Errorf("RetryDelay(100) = %v (должна быть последняя задержка)", got)
	}
	if got := c.RetryDelay(-1); got != 5*time.Second {
		t.Errorf("RetryDelay(-1) = %v", got)
	}
	c2 := Config{}
	if got := c2.RetryDelay(0); got != 0 {
		t.Errorf("пустые задержки: %v", got)
	}
}

func TestParseS3Env(t *testing.T) {
	c := Parse(func(string) string { return "" })
	if c.S3Enabled() {
		t.Error("пустое окружение не должно включать S3")
	}
	env := map[string]string{
		"AWS_S3_ENDPOINT":       "https://s3.selectel.ru",
		"AWS_S3_REGION":         "ru-1",
		"AWS_S3_BUCKET_NAME":    "mtz",
		"AWS_ACCESS_KEY_ID":     "key",
		"AWS_SECRET_ACCESS_KEY": "secret",
		"AWS_S3_PATH_STYLE":     "1",
	}
	c = Parse(func(k string) string { return env[k] })
	if !c.S3Enabled() {
		t.Error("S3 должен быть включён")
	}
	if c.S3Endpoint != "https://s3.selectel.ru" || c.S3Region != "ru-1" || c.S3Bucket != "mtz" ||
		c.S3AccessKey != "key" || c.S3SecretKey != "secret" || !c.S3PathStyle {
		t.Errorf("S3-конфигурация: %+v", c)
	}
	// Без endpoint S3 выключен.
	delete(env, "AWS_S3_ENDPOINT")
	c = Parse(func(k string) string { return env[k] })
	if c.S3Enabled() {
		t.Error("без endpoint S3 должен быть выключен")
	}
}

func TestParseStorageBackend(t *testing.T) {
	c := Parse(func(string) string { return "" })
	if c.StorageBackend != "file" || c.S3Prefix != "" {
		t.Errorf("по умолчанию backend=%q prefix=%q", c.StorageBackend, c.S3Prefix)
	}
	env := map[string]string{"STORAGE_BACKEND": "s3", "S3_PREFIX": "imp", "STORAGE_DIR": "/data"}
	c = Parse(func(k string) string { return env[k] })
	if c.StorageBackend != "s3" || c.S3Prefix != "imp" || c.StorageDir != "/data" {
		t.Errorf("storage-конфигурация: %+v", c)
	}
	sc := c.S3Config()
	if sc.Endpoint != c.S3Endpoint || sc.Bucket != c.S3Bucket || sc.UsePathStyle != c.S3PathStyle {
		t.Errorf("S3Config: %+v", sc)
	}
}

// TestParseUnquotesEnv — значения секретов из GitHub могут попасть в env
// вместе с окружающими кавычками (docker run --env-file кавычки не снимает).
// Тогда amqp.Dial падает на URL вида "\"amqp://...\"".
func TestParseUnquotesEnv(t *testing.T) {
	env := map[string]string{
		"RABBITMQ_URL":          `"amqp://rakov:pw@100.127.58.86:5672/"`,
		"AWS_S3_ENDPOINT":       `'https://s3.selectel.ru'`,
		"AWS_S3_REGION":         ` "ru-1" `,
		"AWS_S3_BUCKET_NAME":    `"user-files"`,
		"AWS_ACCESS_KEY_ID":     `"key"`,
		"AWS_SECRET_ACCESS_KEY": `"secret"`,
		"STORAGE_BACKEND":       `"s3"`,
		"PHOENIX_API_ADDR":      `":8082"`,
		"API_ADDR":              `":8082"`,
		"METRICS_ADDR":          `":9091"`,
	}
	c := Parse(func(k string) string { return env[k] })
	if c.RabbitMQURL != "amqp://rakov:pw@100.127.58.86:5672/" {
		t.Errorf("RABBITMQ_URL = %q", c.RabbitMQURL)
	}
	if c.S3Endpoint != "https://s3.selectel.ru" || c.S3Region != "ru-1" || c.S3Bucket != "user-files" {
		t.Errorf("S3 = %+v", c.S3Config())
	}
	if c.S3AccessKey != "key" || c.S3SecretKey != "secret" || c.StorageBackend != "s3" {
		t.Errorf("S3 creds/backend: %q %q %q", c.S3AccessKey, c.S3SecretKey, c.StorageBackend)
	}
	if c.APIAddr != ":8082" || c.MetricsAddr != ":9091" {
		t.Errorf("адреса: %q %q", c.APIAddr, c.MetricsAddr)
	}
}

func TestUnquoteEnv(t *testing.T) {
	cases := map[string]string{
		`"amqp://a:b@h:5672/"`: "amqp://a:b@h:5672/",
		`'amqp://a:b@h:5672/'`: "amqp://a:b@h:5672/",
		`  " x "  `:            "x",
		`amqp://a:b@h:5672/`:   "amqp://a:b@h:5672/",
		`"`:                    `"`,
		`""`:                   "",
		`x"`:                   `x"`,
		`"x'`:                  `"x'`,
	}
	for in, want := range cases {
		if got := unquoteEnv(in); got != want {
			t.Errorf("unquoteEnv(%q) = %q, ожидалось %q", in, got, want)
		}
	}
}

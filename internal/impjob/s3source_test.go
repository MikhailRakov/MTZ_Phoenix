package impjob

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseS3Path(t *testing.T) {
	cases := []struct {
		in, def     string
		bucket, key string
		wantErr     bool
	}{
		{"s3://mybucket/raw/station_001.bin", "", "mybucket", "raw/station_001.bin", false},
		{"s3:///raw/a.zip", "defbucket", "defbucket", "raw/a.zip", false},
		{"s3://bucket/key", "defbucket", "bucket", "key", false},
		{"s3://bucket", "", "", "", true},
		{"s3:///key", "", "", "", true},
		{"s3://bucket/", "", "", "", true},
		{"s3://bucket//x.zip", "", "bucket", "x.zip", false},
	}
	for _, c := range cases {
		b, k, err := ParseS3Path(c.in, c.def)
		if (err != nil) != c.wantErr {
			t.Errorf("ParseS3Path(%q): err=%v, ожидалось err=%v", c.in, err, c.wantErr)
			continue
		}
		if err != nil {
			if !errors.Is(err, ErrPermanent) {
				t.Errorf("ParseS3Path(%q): ошибка не ErrPermanent: %v", c.in, err)
			}
			continue
		}
		if b != c.bucket || k != c.key {
			t.Errorf("ParseS3Path(%q) = %q,%q; ожидалось %q,%q", c.in, b, k, c.bucket, c.key)
		}
	}
}

func TestMultiInputSourceRouting(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "data.bin")
	if err := os.WriteFile(p, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	src := NewInputSource(S3Config{}) // S3 не настроен
	name, data, err := src.Load(context.Background(), p)
	if err != nil {
		t.Fatalf("локальный путь: %v", err)
	}
	if name != "data.bin" || string(data) != "hello" {
		t.Errorf("локальный путь: %q %q", name, data)
	}
	// file:// работает.
	if _, data, err := src.Load(context.Background(), "file://"+p); err != nil || string(data) != "hello" {
		t.Errorf("file://: %v %q", err, data)
	}
	// s3:// при отсутствии настроек — ErrPermanent.
	_, _, err = src.Load(context.Background(), "s3://bucket/key")
	if err == nil || !strings.Contains(err.Error(), "S3 не настроен") {
		t.Errorf("s3:// без настроек: %v", err)
	}
}

// fakeS3 — минимальный S3-совместимый сервер: GET /{bucket}/{key}.
func fakeS3(t *testing.T, objects map[string]string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		path := strings.TrimPrefix(r.URL.Path, "/")
		if body, ok := objects[path]; ok {
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = io.WriteString(w, body)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`)
	}))
}

func TestS3InputSourceLoad(t *testing.T) {
	srv := fakeS3(t, map[string]string{
		"mybucket/raw/station_001.bin": "S3-BYTES",
		"mybucket/raw/archive.zip":     "PK\x03\x04 fake zip",
	})
	defer srv.Close()

	src := NewS3InputSource(S3Config{
		Endpoint: srv.URL, Region: "ru-1", Bucket: "mybucket",
		AccessKey: "key", SecretKey: "secret", UsePathStyle: true,
	})

	name, data, err := src.Load(context.Background(), "s3://mybucket/raw/station_001.bin")
	if err != nil {
		t.Fatalf("загрузка: %v", err)
	}
	if name != "station_001.bin" || string(data) != "S3-BYTES" {
		t.Errorf("получено %q %q", name, data)
	}

	// Бакет по умолчанию для s3:///key.
	name, data, err = src.Load(context.Background(), "s3:///raw/archive.zip")
	if err != nil {
		t.Fatalf("загрузка по умолчанию: %v", err)
	}
	if name != "archive.zip" || !strings.HasPrefix(string(data), "PK") {
		t.Errorf("получено %q %q", name, data)
	}

	// Нет объекта → временная ошибка (можно повторить).
	_, _, err = src.Load(context.Background(), "s3://mybucket/raw/missing.bin")
	if err == nil {
		t.Fatal("ожидалась ошибка для отсутствующего объекта")
	}
	if !errors.Is(err, ErrTransient) {
		t.Errorf("нет объекта: ожидалась ErrTransient, получено %v", err)
	}
}

func TestS3InputSourcePermanent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`)
	}))
	defer srv.Close()
	src := NewS3InputSource(S3Config{Endpoint: srv.URL, Region: "ru-1", Bucket: "b", AccessKey: "k", SecretKey: "s", UsePathStyle: true})
	_, _, err := src.Load(context.Background(), "s3://b/k")
	if err == nil || !errors.Is(err, ErrPermanent) {
		t.Errorf("AccessDenied: ожидалась ErrPermanent, получено %v", err)
	}
	// Некорректный путь — постоянная ошибка без обращения к сети.
	_, _, err = src.Load(context.Background(), "s3://b")
	if err == nil || !errors.Is(err, ErrPermanent) {
		t.Errorf("плохой путь: ожидалась ErrPermanent, получено %v", err)
	}
}

func TestMultiInputSourceS3(t *testing.T) {
	srv := fakeS3(t, map[string]string{"b/k.zip": "ZIPDATA"})
	defer srv.Close()
	src := NewInputSource(S3Config{Endpoint: srv.URL, Region: "ru-1", AccessKey: "k", SecretKey: "s", UsePathStyle: true})
	name, data, err := src.Load(context.Background(), "s3://b/k.zip")
	if err != nil {
		t.Fatalf("s3 через MultiInputSource: %v", err)
	}
	if name != "k.zip" || string(data) != "ZIPDATA" {
		t.Errorf("получено %q %q", name, data)
	}
}

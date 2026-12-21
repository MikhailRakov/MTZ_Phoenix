package s3client

import (
	"context"
	"testing"
)

func TestEnabled(t *testing.T) {
	if (Config{}).Enabled() {
		t.Error("пустая конфигурация не должна быть включена")
	}
	if !(Config{Endpoint: "https://s3", AccessKey: "k", SecretKey: "s"}).Enabled() {
		t.Error("endpoint+ключи должны включать S3")
	}
	if (Config{Endpoint: "https://s3", AccessKey: "k"}).Enabled() {
		t.Error("без секретного ключа S3 выключен")
	}
	if (Config{AccessKey: "k", SecretKey: "s"}).Enabled() {
		t.Error("без endpoint S3 выключен")
	}
}

func TestNewClient(t *testing.T) {
	c, err := New(context.Background(), Config{Endpoint: "http://127.0.0.1:1", Region: "ru-1", AccessKey: "k", SecretKey: "s", UsePathStyle: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c == nil {
		t.Fatal("клиент nil")
	}
	// Пустой регион → us-east-1 (ошибки нет).
	if _, err := New(context.Background(), Config{Endpoint: "http://127.0.0.1:1", AccessKey: "k", SecretKey: "s"}); err != nil {
		t.Fatalf("New без региона: %v", err)
	}
}

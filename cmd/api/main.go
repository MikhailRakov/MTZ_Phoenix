// cmd/api — API-сервис задач импеданса MTZ_Phoenix.
//
// Принимает задачи (JSON или multipart-загрузку), публикует их в очередь
// impedance_queue, отдаёт статус/результат/SSE и метрики Prometheus.
// Тяжёлые вычисления выполняет отдельный процесс cmd/consumer.
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"mtz_phoenix/internal/api"
	"mtz_phoenix/internal/config"
	"mtz_phoenix/internal/impstore"
	"mtz_phoenix/internal/rabbitmq"
	"mtz_phoenix/pkg/logging"
)

func main() {
	logger := logging.Setup()
	cfg := config.Load()

	store, err := impstore.NewStore(context.Background(), cfg.StorageBackend, cfg.StorageDir, cfg.S3Prefix, cfg.S3Config())
	if err != nil {
		logger.Fatalf("хранилище (%s): %v", cfg.StorageBackend, err)
	}
	pub := rabbitmq.NewPublisher(cfg.RabbitMQURL)

	srv := api.NewServer(cfg, store, pub, logger)
	httpSrv := &http.Server{
		Addr:              cfg.APIAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		logger.Infof("API: слушаю %s (очередь %s, хранилище %s)", cfg.APIAddr, cfg.RabbitMQQueue, cfg.StorageBackend)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatalf("HTTP-сервер: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	logger.Info("API: остановка…")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(ctx); err != nil {
		logger.Warnf("остановка HTTP: %v", err)
	}
	if err := pub.Close(); err != nil {
		logger.Warnf("закрытие RabbitMQ: %v", err)
	}
	logger.Info("API: остановлен")
}

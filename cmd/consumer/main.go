// cmd/consumer — консьюмер очереди impedance_queue MTZ_Phoenix.
//
// Изолирует тяжёлые вычисления «временные ряды → тензор импеданса (Profiles.dat)»
// от API-сервиса. Консьюмер:
//   - объявляет очереди impedance_queue / impedance_retry / impedance_dead (durable + DLX);
//   - читает с prefetch=1 и ручным подтверждением, реконнектится с backoff 5→60 с;
//   - временные ошибки отправляет в impedance_retry с TTL-задержкой (5s/15s/45s/2m/5m),
//     после MaxRetries — в impedance_dead; постоянные — Ack + статус failed;
//   - публикует события в exchange impedance_events;
//   - отдаёт метрики Prometheus на METRICS_ADDR.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"mtz_phoenix/internal/api"
	"mtz_phoenix/internal/config"
	"mtz_phoenix/internal/impjob"
	"mtz_phoenix/internal/impstore"
	"mtz_phoenix/internal/rabbitmq"
	"mtz_phoenix/pkg/logging"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"
)

func main() {
	logger := logging.Setup()
	cfg := config.Load()

	store, err := impstore.NewStore(context.Background(), cfg.StorageBackend, cfg.StorageDir, cfg.S3Prefix, cfg.S3Config())
	if err != nil {
		logger.Fatalf("хранилище (%s): %v", cfg.StorageBackend, err)
	}

	proc := impjob.NewProcessor(store, logger)
	// Входные данные: s3://bucket/key → S3 (те же AWS_* переменные, что в MTZ_S),
	// иначе локальный путь / file://. Если S3 не настроен, s3:// вернёт понятную
	// постоянную ошибку.
	proc.Source = impjob.NewInputSource(impjob.S3Config{
		Endpoint: cfg.S3Endpoint, Region: cfg.S3Region, Bucket: cfg.S3Bucket,
		AccessKey: cfg.S3AccessKey, SecretKey: cfg.S3SecretKey, UsePathStyle: cfg.S3PathStyle,
	})
	proc.MaxRetry = cfg.MaxRetries
	proc.Retry = cfg.RetryDelays
	proc.TTL = cfg.ProcessingTTL
	proc.Scale = impjob.DefaultImpedanceScale
	proc.Callb = impjob.HTTPCallback(cfg.CallbackSecret)

	metrics := api.NewMetrics()
	queueSnap := api.NewQueueSnapshot()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	// HTTP-сервер метрик консьюмера.
	metricsSrv := startMetricsServer(cfg, metrics, queueSnap, logger)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		runSupervisor(ctx, cfg, proc, metrics, queueSnap, logger)
	}()

	<-stop
	logger.Info("consumer: остановка…")
	cancel()
	shutdownCtx, shCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shCancel()
	_ = metricsSrv.Shutdown(shutdownCtx)
	wg.Wait()
	logger.Info("consumer: остановлен")
}

// startMetricsServer поднимает /metrics и /healthz.
func startMetricsServer(cfg config.Config, metrics *api.Metrics, qs *api.QueueSnapshot, logger *logrus.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		var sb strings.Builder
		metrics.WritePrometheus(&sb, qs)
		_, _ = w.Write([]byte(sb.String()))
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","service":"mtz-impedance-consumer"}`))
	})
	srv := &http.Server{Addr: cfg.MetricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		logger.Infof("consumer: метрики на %s", cfg.MetricsAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Errorf("HTTP метрик: %v", err)
		}
	}()
	return srv
}

// runSupervisor — цикл реконнекта: Dial → DeclareQueues → Qos → Consume.
// При обрыве соединения переподключается с задержкой 5→60 с.
func runSupervisor(ctx context.Context, cfg config.Config, proc *impjob.Processor, metrics *api.Metrics, qs *api.QueueSnapshot, logger *logrus.Logger) {
	backoff := 5 * time.Second
	const maxBackoff = 60 * time.Second
	queue := cfg.RabbitMQQueue
	if queue == "" {
		queue = rabbitmq.QueueImpedance
	}
	for {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		err := consumeSession(ctx, cfg, queue, proc, metrics, qs, logger)
		if ctx.Err() != nil {
			return
		}
		// Если сессия прожила долго — сбрасываем backoff.
		if time.Since(start) > 2*time.Minute {
			backoff = 5 * time.Second
		}
		logger.Errorf("consumer: сессия очереди %s завершилась (%v); повтор через %s", queue, err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

// consumeSession — одно соединение с брокером: объявление очередей и чтение.
func consumeSession(ctx context.Context, cfg config.Config, queue string, proc *impjob.Processor, metrics *api.Metrics, qs *api.QueueSnapshot, logger *logrus.Logger) error {
	conn, err := amqp.DialConfig(cfg.RabbitMQURL, amqp.Config{
		Heartbeat: 30 * time.Second,
		Locale:    "en_US",
	})
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	logger.Infof("consumer: подключён к RabbitMQ, очередь %s", queue)

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("channel: %w", err)
	}
	defer ch.Close()
	if err := rabbitmq.DeclareQueues(ch); err != nil {
		return fmt.Errorf("объявление очередей: %w", err)
	}
	if err := ch.Qos(cfg.Prefetch, 0, false); err != nil {
		return fmt.Errorf("qos: %w", err)
	}
	pub := rabbitmq.NewPublisher(cfg.RabbitMQURL)
	defer pub.Close()

	// Отдельный канал для публикаций/ретраев, чтобы не блокировать канал чтения?
	// Один publisher (со своим соединением) уже отдельный; но метрики/инспекцию делаем по этому ch.

	// Периодический снимок очередей для метрик. Используем отдельный канал:
	// amqp.Channel не безопасен для конкурентного использования.
	inspectCh, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("channel для инспекции: %w", err)
	}
	defer inspectCh.Close()
	sessionDone := make(chan struct{})
	defer close(sessionDone)
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	go func() {
		for {
			select {
			case <-sessionDone:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, q := range []string{queue, rabbitmq.QueueRetry, rabbitmq.QueueDead} {
					if st, err := rabbitmq.InspectQueue(inspectCh, q); err == nil {
						qs.Set(api.QueueStat{Queue: q, Messages: st.Messages, Consumers: st.Consumers, Unacked: qs.Unacked(q)})
					}
				}
			}
		}
	}()

	deliveries, err := ch.Consume(queue, cfg.ConsumerName, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case aerr := <-closed:
			return fmt.Errorf("канал закрыт: %v", aerr)
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("поток доставок закрыт")
			}
			metrics.IncConsumed()
			qs.SetUnacked(queue, qs.Unacked(queue)+1)
			handleDelivery(ctx, d, proc, pub, metrics, logger)
			qs.SetUnacked(queue, qs.Unacked(queue)-1)
		}
	}
}

// handleDelivery обрабатывает одно сообщение и решает его судьбу (ack/retry/dead).
func handleDelivery(ctx context.Context, d amqp.Delivery, proc *impjob.Processor, pub *rabbitmq.ConfirmModePublisher, metrics *api.Metrics, logger *logrus.Logger) {
	msg, err := impjob.DecodeMessage(d.Body)
	if err != nil {
		// Некорректное сообщение — подтверждаем и логируем (повтор не поможет).
		logger.Errorf("некорректное сообщение (%s): %v", d.MessageId, err)
		_ = d.Ack(false)
		metrics.IncTaskStatus("failed")
		return
	}
	start := time.Now()
	out, herr := proc.Handle(ctx, msg)
	dur := time.Since(start)
	metrics.ObserveProcessing(dur)

	switch {
	case out.Dead:
		metrics.IncDead()
		_ = d.Ack(false)
		body, _ := impjob.EncodeMessage(msg)
		if err := pub.PublishDead(ctx, body, msg.TaskID); err != nil {
			logger.Errorf("публикация в dead (%s): %v", msg.TaskID, err)
		}
		metrics.IncTaskStatus(out.Status)
		_ = pub.PublishEvent(ctx, msg.TaskID, out.Status, nil)
	case out.Retry:
		metrics.IncRetry()
		_ = d.Ack(false)
		msg.Attempt++
		body, _ := impjob.EncodeMessage(msg)
		delay := out.RetryDelay
		if delay <= 0 {
			delay = 5 * time.Second
		}
		if err := pub.PublishRetry(ctx, body, msg.TaskID, delay); err != nil {
			logger.Errorf("публикация retry (%s): %v", msg.TaskID, err)
		}
		_ = pub.PublishEvent(ctx, msg.TaskID, "retry", map[string]any{"delay": delay.Seconds()})
	default:
		_ = d.Ack(false)
		if out.Status != "" {
			metrics.IncTaskStatus(out.Status)
			_ = pub.PublishEvent(ctx, msg.TaskID, out.Status, nil)
		}
	}
	if herr != nil {
		logger.Warnf("задача %s: %v (статус=%s, %.1f с)", msg.TaskID, herr, out.Status, dur.Seconds())
	} else {
		logger.Infof("задача %s: статус=%s (%.1f с)", msg.TaskID, out.Status, dur.Seconds())
	}
}

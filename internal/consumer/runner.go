package consumer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"
)

const (
	defaultConsumerName = "mtz-phoenix-consumer"
	defaultPrefetch     = 1
	defaultRetryDelay   = 60 * time.Second
)

// RunConfig — параметры RabbitMQ-режима.
type RunConfig struct {
	RabbitURL    string
	Queue        string
	ConsumerName string
	Prefetch     int
	RetryDelay   time.Duration
}

// Run работает до отмены ctx или фатальной ошибки конфигурации. Обрывы
// соединения и закрытие канала RabbitMQ переживаются переподключением с
// backoff 5→60 секунд.
func Run(ctx context.Context, cfg RunConfig, svc *Service, logger *logrus.Logger) error {
	cfg = normalizeRunConfig(cfg)
	if strings.TrimSpace(cfg.RabbitURL) == "" {
		return errors.New("phoenix consumer: не задан RABBITMQ_URL")
	}
	if svc == nil || svc.Store == nil || svc.Processor == nil {
		return errors.New("phoenix consumer: service не инициализирован")
	}
	if logger == nil {
		logger = logrus.StandardLogger()
	}

	backoff := 5 * time.Second
	const maxBackoff = 60 * time.Second
	for {
		if ctx.Err() != nil {
			return nil
		}
		started := time.Now()
		err := consumeSession(ctx, cfg, svc, logger)
		if ctx.Err() != nil {
			return nil
		}
		if time.Since(started) > 2*time.Minute {
			backoff = 5 * time.Second
		}
		logger.Errorf("phoenix consumer: сессия очереди %s завершилась: %v; переподключение через %s", cfg.Queue, err, backoff)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func normalizeRunConfig(cfg RunConfig) RunConfig {
	cfg.RabbitURL = unquoteEnv(cfg.RabbitURL)
	cfg.Queue = strings.TrimSpace(unquoteEnv(cfg.Queue))
	if cfg.Queue == "" {
		cfg.Queue = QueuePhoenixConversion
	}
	cfg.ConsumerName = strings.TrimSpace(unquoteEnv(cfg.ConsumerName))
	if cfg.ConsumerName == "" {
		cfg.ConsumerName = defaultConsumerName
	}
	if cfg.Prefetch <= 0 {
		cfg.Prefetch = defaultPrefetch
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = defaultRetryDelay
	}
	return cfg
}

func consumeSession(ctx context.Context, cfg RunConfig, svc *Service, logger *logrus.Logger) error {
	conn, err := amqp.DialConfig(cfg.RabbitURL, amqp.Config{
		Heartbeat: 30 * time.Second,
		Locale:    "en_US",
	})
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("channel: %w", err)
	}
	defer ch.Close()

	// Очередь уже объявляет MTZ_S ровно с этими аргументами. Повторное
	// идемпотентное объявление защищает от запуска консьюмера раньше сервера.
	if _, err := ch.QueueDeclare(cfg.Queue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("queue declare %s: %w", cfg.Queue, err)
	}
	if err := ch.Qos(cfg.Prefetch, 0, false); err != nil {
		return fmt.Errorf("qos: %w", err)
	}
	deliveries, err := ch.Consume(cfg.Queue, cfg.ConsumerName, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume %s: %w", cfg.Queue, err)
	}
	logger.Infof("phoenix consumer: подключён к RabbitMQ, очередь %s, prefetch=%d", cfg.Queue, cfg.Prefetch)

	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case aerr := <-closed:
			if aerr == nil {
				return errors.New("канал RabbitMQ закрыт")
			}
			return fmt.Errorf("канал RabbitMQ закрыт: %w", aerr)
		case delivery, ok := <-deliveries:
			if !ok {
				return errors.New("поток доставок RabbitMQ закрыт")
			}
			if err := handleDelivery(ctx, delivery, svc, cfg.RetryDelay, logger); err != nil {
				return err
			}
		}
	}
}

func handleDelivery(
	ctx context.Context,
	delivery amqp.Delivery,
	svc *Service,
	retryDelay time.Duration,
	logger *logrus.Logger,
) error {
	msg, err := DecodeMessage(delivery.Body)
	if err != nil {
		logger.Errorf("phoenix consumer: некорректное сообщение: %v; тело=%s", err, string(delivery.Body))
		if rejectErr := delivery.Reject(false); rejectErr != nil {
			return fmt.Errorf("reject: %w", rejectErr)
		}
		return nil
	}

	out, handleErr := svc.Handle(ctx, msg, delivery.Redelivered)
	if handleErr != nil {
		logger.WithField("task_id", msg.TaskID).Warnf("phoenix consumer: результат=%s, ошибка: %v", out.Status, handleErr)
	}

	if out.Requeue {
		if ctx.Err() != nil {
			_ = delivery.Nack(false, true)
			return ctx.Err()
		}
		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = delivery.Nack(false, true)
			return ctx.Err()
		case <-timer.C:
		}
		if err := delivery.Nack(false, true); err != nil {
			return fmt.Errorf("nack(requeue): %w", err)
		}
		return nil
	}
	if out.Ack {
		if err := delivery.Ack(false); err != nil {
			return fmt.Errorf("ack: %w", err)
		}
	}
	return nil
}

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

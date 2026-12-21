// Package rabbitmq — соединение, объявление очередей и публикация/чтение
// сообщений очереди impedance_queue.
//
// Схема (docs/03-impedance-queue-plan.md):
//
//	impedance_queue (durable) ── x-dead-letter-exchange=impedance_dlx ──► impedance_dead
//	        ▲                                                                  (routing key impedance_failed)
//	        │ x-dead-letter-routing-key=impedance_queue (default exchange)
//	impedance_retry (durable, per-message TTL 5s/15s/45s/2m/5m)
package rabbitmq

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Имена очередей и обменников.
const (
	QueueImpedance = "impedance_queue"
	QueueRetry     = "impedance_retry"
	QueueDead      = "impedance_dead"

	ExchangeDLX    = "impedance_dlx"
	RoutingFailed  = "impedance_failed"
	ExchangeEvents = "impedance_events"
)

// QueueArgs — аргументы очередей (вынесены для тестов и проверки конфигурации).
type QueueArgs struct {
	Impedance amqp.Table
	Retry     amqp.Table
	Dead      amqp.Table
}

// BuildQueueArgs собирает аргументы очередей.
//   - impedance_queue: DLX=impedance_dlx, routing key impedance_failed;
//   - impedance_retry: dead-letter обратно в impedance_queue (default exchange);
//   - impedance_dead: без аргументов.
func BuildQueueArgs() QueueArgs {
	return QueueArgs{
		Impedance: amqp.Table{
			"x-dead-letter-exchange":    ExchangeDLX,
			"x-dead-letter-routing-key": RoutingFailed,
		},
		Retry: amqp.Table{
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": QueueImpedance,
		},
		Dead: amqp.Table{},
	}
}

// DeclareQueues объявляет обменники и очереди (идемпотентно).
func DeclareQueues(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(ExchangeDLX, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("rabbitmq: объявление %s: %w", ExchangeDLX, err)
	}
	if err := ch.ExchangeDeclare(ExchangeEvents, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("rabbitmq: объявление %s: %w", ExchangeEvents, err)
	}
	args := BuildQueueArgs()
	if _, err := ch.QueueDeclare(QueueImpedance, true, false, false, false, args.Impedance); err != nil {
		return fmt.Errorf("rabbitmq: объявление %s: %w", QueueImpedance, err)
	}
	if _, err := ch.QueueDeclare(QueueRetry, true, false, false, false, args.Retry); err != nil {
		return fmt.Errorf("rabbitmq: объявление %s: %w", QueueRetry, err)
	}
	if _, err := ch.QueueDeclare(QueueDead, true, false, false, false, args.Dead); err != nil {
		return fmt.Errorf("rabbitmq: объявление %s: %w", QueueDead, err)
	}
	if err := ch.QueueBind(QueueDead, RoutingFailed, ExchangeDLX, false, nil); err != nil {
		return fmt.Errorf("rabbitmq: привязка %s: %w", QueueDead, err)
	}
	return nil
}

// ConfirmModePublisher — публикатор с publisher confirms и переподключением.
type ConfirmModePublisher struct {
	URL    string
	mu     sync.Mutex
	conn   *amqp.Connection
	ch     *amqp.Channel
	closed bool
}

// NewPublisher создаёт публикатор (подключение ленивое, при первом вызове).
func NewPublisher(url string) *ConfirmModePublisher {
	return &ConfirmModePublisher{URL: url}
}

func (p *ConfirmModePublisher) channel() (*amqp.Channel, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, fmt.Errorf("rabbitmq: publisher closed")
	}
	if p.ch != nil && !p.ch.IsClosed() && p.conn != nil && !p.conn.IsClosed() {
		return p.ch, nil
	}
	if p.conn != nil {
		_ = p.conn.Close()
	}
	conn, err := amqp.Dial(p.URL)
	if err != nil {
		return nil, fmt.Errorf("rabbitmq: подключение: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq: confirm mode: %w", err)
	}
	if err := DeclareQueues(ch); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, err
	}
	p.conn, p.ch = conn, ch
	return ch, nil
}

// Close закрывает соединение публикатора.
func (p *ConfirmModePublisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	if p.ch != nil {
		_ = p.ch.Close()
		p.ch = nil
	}
	if p.conn != nil {
		err := p.conn.Close()
		p.conn = nil
		return err
	}
	return nil
}

func publishWithConfirm(ch *amqp.Channel, exchange, routingKey string, d amqp.Publishing) error {
	confirms, err := ch.PublishWithDeferredConfirmWithContext(context.Background(), exchange, routingKey, false, false, d)
	if err != nil {
		return err
	}
	if confirms != nil {
		ok, err := confirms.WaitContext(context.Background())
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("rabbitmq: брокер отклонил сообщение (nack)")
		}
	}
	return nil
}

// PublishTask публикует сообщение задачи в impedance_queue (persistent JSON).
// Тело должно содержать поле task_id — оно дублируется в MessageId.
func (p *ConfirmModePublisher) PublishTask(ctx context.Context, body []byte, taskID string) error {
	ch, err := p.channel()
	if err != nil {
		return err
	}
	d := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    taskID,
		Timestamp:    time.Now().UTC(),
		Body:         body,
	}
	confirms, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", QueueImpedance, false, false, d)
	if err == nil && confirms != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-confirms.Done():
			if !confirms.Acked() {
				return fmt.Errorf("rabbitmq: брокер отклонил сообщение (nack)")
			}
		}
	}
	if err != nil {
		// соединение могло умереть — следующая попытка переподключится
		return fmt.Errorf("rabbitmq: публикация в %s: %w", QueueImpedance, err)
	}
	return nil
}

// PublishRetry публикует сообщение в impedance_retry с TTL = delay, после чего
// оно возвращается в impedance_queue через dead-letter.
func (p *ConfirmModePublisher) PublishRetry(ctx context.Context, body []byte, taskID string, delay time.Duration) error {
	ch, err := p.channel()
	if err != nil {
		return err
	}
	if delay < 0 {
		delay = 0
	}
	d := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    taskID,
		Timestamp:    time.Now().UTC(),
		Expiration:   strconv.FormatInt(delay.Milliseconds(), 10),
		Body:         body,
	}
	if _, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", QueueRetry, false, false, d); err != nil {
		return fmt.Errorf("rabbitmq: публикация в %s: %w", QueueRetry, err)
	}
	return nil
}

// PublishDead публикует сообщение в DLX-обменник (routing key impedance_failed → impedance_dead).
func (p *ConfirmModePublisher) PublishDead(ctx context.Context, body []byte, taskID string) error {
	ch, err := p.channel()
	if err != nil {
		return err
	}
	d := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    taskID,
		Timestamp:    time.Now().UTC(),
		Body:         body,
	}
	if _, err := ch.PublishWithDeferredConfirmWithContext(ctx, ExchangeDLX, RoutingFailed, false, false, d); err != nil {
		return fmt.Errorf("rabbitmq: публикация в DLX: %w", err)
	}
	return nil
}

// PublishEvent публикует событие смены статуса задачи (topic exchange impedance_events).
func (p *ConfirmModePublisher) PublishEvent(ctx context.Context, taskID, status string, extra map[string]any) error {
	ch, err := p.channel()
	if err != nil {
		return err
	}
	ev := map[string]any{"task_id": taskID, "status": status, "ts": time.Now().UTC().Format(time.RFC3339Nano)}
	for k, v := range extra {
		ev[k] = v
	}
	body, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	d := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    taskID,
		Timestamp:    time.Now().UTC(),
		Body:         body,
	}
	_, err = ch.PublishWithDeferredConfirmWithContext(ctx, ExchangeEvents, "task."+status, false, false, d)
	return err
}

// QueueStats — счётчики очереди для метрик/диагностики.
type QueueStats struct {
	Name      string `json:"name"`
	Messages  int    `json:"messages"`
	Consumers int    `json:"consumers"`
	Unacked   int    `json:"unacked"`
}

// InspectQueue возвращает счётчики очереди (requires management/queue inspect API via passive declare).
func InspectQueue(ch *amqp.Channel, name string) (QueueStats, error) {
	q, err := ch.QueueInspect(name)
	if err != nil {
		return QueueStats{}, err
	}
	return QueueStats{Name: name, Messages: q.Messages, Consumers: q.Consumers}, nil
}

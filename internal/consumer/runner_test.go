package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type ackRecorder struct {
	acks    int
	nacks   int
	rejects int
	requeue bool
}

func (a *ackRecorder) Ack(uint64, bool) error {
	a.acks++
	return nil
}

func (a *ackRecorder) Nack(_ uint64, _ bool, requeue bool) error {
	a.nacks++
	a.requeue = requeue
	return nil
}

func (a *ackRecorder) Reject(_ uint64, requeue bool) error {
	a.rejects++
	a.requeue = requeue
	return nil
}

func TestNormalizeRunConfigDefaults(t *testing.T) {
	cfg := normalizeRunConfig(RunConfig{
		RabbitURL: ` "amqp://guest:guest@localhost:5672/" `,
		Queue:     "",
	})
	if cfg.RabbitURL != "amqp://guest:guest@localhost:5672/" {
		t.Fatalf("RabbitURL не нормализован: %q", cfg.RabbitURL)
	}
	if cfg.Queue != QueuePhoenixConversion {
		t.Fatalf("Queue = %q, want %q", cfg.Queue, QueuePhoenixConversion)
	}
	if cfg.ConsumerName != defaultConsumerName || cfg.Prefetch != defaultPrefetch || cfg.RetryDelay != defaultRetryDelay {
		t.Fatalf("неожиданные defaults: %+v", cfg)
	}
}

func TestRunRequiresRabbitURL(t *testing.T) {
	svc := NewService(newMemoryStore(), &fakeProcessor{}, testBucket, testLogger())
	err := Run(context.Background(), RunConfig{}, svc, testLogger())
	if err == nil || err.Error() != "phoenix consumer: не задан RABBITMQ_URL" {
		t.Fatalf("Run без RABBITMQ_URL: %v", err)
	}
}

func TestHandleDeliveryInvalidJSONRejectsWithoutRequeue(t *testing.T) {
	ack := &ackRecorder{}
	delivery := amqp.Delivery{
		Acknowledger: ack,
		Body:         []byte(`{"user_id":`),
	}
	err := handleDelivery(context.Background(), delivery, nil, time.Millisecond, testLogger())
	if err != nil {
		t.Fatalf("handleDelivery: %v", err)
	}
	if ack.rejects != 1 || ack.requeue || ack.acks != 0 || ack.nacks != 0 {
		t.Fatalf("битый JSON должен быть Reject(false): %+v", ack)
	}
}

func TestHandleDeliveryAckSuccess(t *testing.T) {
	store := newMemoryStore()
	msg := validMessage()
	msg.MetadataKey = ""
	proc := &fakeProcessor{}
	svc := NewService(store, proc, testBucket, testLogger())
	body, _ := json.Marshal(msg)
	ack := &ackRecorder{}
	delivery := amqp.Delivery{
		Acknowledger: ack,
		Body:         body,
	}

	if err := handleDelivery(context.Background(), delivery, svc, time.Millisecond, testLogger()); err != nil {
		t.Fatalf("handleDelivery: %v", err)
	}
	if ack.acks != 1 || ack.nacks != 0 || ack.rejects != 0 {
		t.Fatalf("успешная задача должна быть Ack: %+v", ack)
	}
}

func TestHandleDeliveryRequeueTransient(t *testing.T) {
	store := newMemoryStore()
	msg := validMessage()
	msg.MetadataKey = ""
	proc := &fakeProcessor{err: errors.New("temporary")}
	svc := NewService(store, proc, testBucket, testLogger())
	body, _ := json.Marshal(msg)
	ack := &ackRecorder{}
	delivery := amqp.Delivery{
		Acknowledger: ack,
		Body:         body,
	}

	if err := handleDelivery(context.Background(), delivery, svc, time.Millisecond, testLogger()); err != nil {
		t.Fatalf("handleDelivery: %v", err)
	}
	if ack.nacks != 1 || !ack.requeue || ack.acks != 0 || ack.rejects != 0 {
		t.Fatalf("transient-ошибка должна быть Nack(requeue=true): %+v", ack)
	}
}

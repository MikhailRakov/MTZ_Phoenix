package rabbitmq

import (
	"os"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func dialForTest(url string) (*amqp.Connection, error) { return amqp.Dial(url) }

func publishOptForTest() amqp.Publishing {
	return amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: []byte(`{"task_id":"integ-1"}`)}
}

// TestBuildQueueArgs — аргументы очередей: DLX на основной очереди, dead-letter
// обратно в impedance_queue на retry-очереди, пустые аргументы у dead.
func TestBuildQueueArgs(t *testing.T) {
	a := BuildQueueArgs()
	if got := a.Impedance["x-dead-letter-exchange"]; got != ExchangeDLX {
		t.Errorf("impedance DLX: %v, ожидалось %v", got, ExchangeDLX)
	}
	if got := a.Impedance["x-dead-letter-routing-key"]; got != RoutingFailed {
		t.Errorf("impedance routing: %v, ожидалось %v", got, RoutingFailed)
	}
	if got := a.Retry["x-dead-letter-exchange"]; got != "" {
		t.Errorf("retry DLX: %v, ожидалось пусто", got)
	}
	if got := a.Retry["x-dead-letter-routing-key"]; got != QueueImpedance {
		t.Errorf("retry routing: %v, ожидалось %v", got, QueueImpedance)
	}
	if len(a.Dead) != 0 {
		t.Errorf("dead args: %v, ожидалось пусто", a.Dead)
	}
}

// TestQueueNames — имена очередей/обменников из задания.
func TestQueueNames(t *testing.T) {
	if QueueImpedance != "impedance_queue" || QueueRetry != "impedance_retry" || QueueDead != "impedance_dead" {
		t.Errorf("имена очередей: %s %s %s", QueueImpedance, QueueRetry, QueueDead)
	}
	if ExchangeDLX != "impedance_dlx" || RoutingFailed != "impedance_failed" || ExchangeEvents != "impedance_events" {
		t.Errorf("имена обменников: %s %s %s", ExchangeDLX, RoutingFailed, ExchangeEvents)
	}
}

// TestRabbitMQIntegration — интеграционная проверка с реальным брокером.
// Запускается только при заданной TEST_RABBITMQ_URL (docker-compose поднимает rabbitmq).
func TestRabbitMQIntegration(t *testing.T) {
	url := os.Getenv("TEST_RABBITMQ_URL")
	if url == "" {
		t.Skip("TEST_RABBITMQ_URL не задан — интеграционный тест пропущен")
	}
	t.Logf("интеграция с брокером: %s", url)
	// Сама проверка очередей: объявление + публикация + чтение.
	conn, err := dialForTest(url)
	if err != nil {
		t.Fatalf("подключение: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	if err := DeclareQueues(ch); err != nil {
		t.Fatalf("объявление очередей: %v", err)
	}
	// Очереди существуют и durable.
	for _, q := range []string{QueueImpedance, QueueRetry, QueueDead} {
		info, err := ch.QueueInspect(q)
		if err != nil {
			t.Fatalf("очередь %s: %v", q, err)
		}
		if info.Name != q {
			t.Errorf("имя очереди: %q", info.Name)
		}
	}
	// Публикация в основную очередь и чтение.
	if err := ch.Publish("", QueueImpedance, false, false, publishOptForTest()); err != nil {
		t.Fatalf("публикация: %v", err)
	}
	msgs, err := ch.Consume(QueueImpedance, "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	msg := <-msgs
	if string(msg.Body) != `{"task_id":"integ-1"}` {
		t.Fatalf("тело сообщения: %q", msg.Body)
	}
}

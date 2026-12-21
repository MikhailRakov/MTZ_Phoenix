package api

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics — счётчики сервиса в формате Prometheus (без внешних зависимостей).
// Используется API-сервисом и консьюмером (каждый — в своём процессе).
type Metrics struct {
	tasksCreated atomic.Int64
	tasksDone    atomic.Int64
	tasksFailed  atomic.Int64
	tasksRetry   atomic.Int64
	tasksDead    atomic.Int64
	consumed     atomic.Int64

	processCount atomic.Int64
	processSumNs atomic.Int64
	// гистограмма времени обработки: верхние границы (секунды)
	histMu      sync.Mutex
	histBuckets []float64 // границы
	histCounts  []int64
}

// HistogramBounds — границы корзин времени обработки (с).
var HistogramBounds = []float64{0.1, 0.5, 1, 5, 15, 60, 300, 900}

// NewMetrics — конструктор.
func NewMetrics() *Metrics {
	m := &Metrics{histBuckets: append([]float64(nil), HistogramBounds...)}
	m.histCounts = make([]int64, len(m.histBuckets)+1)
	return m
}

// IncTasksCreated — создана задача.
func (m *Metrics) IncTasksCreated() { m.tasksCreated.Add(1) }

// IncTaskStatus — завершена задача со статусом (done/failed).
func (m *Metrics) IncTaskStatus(status string) {
	switch status {
	case "done":
		m.tasksDone.Add(1)
	case "failed":
		m.tasksFailed.Add(1)
	}
}

// IncRetry — задача отправлена на повтор.
func (m *Metrics) IncRetry() { m.tasksRetry.Add(1) }

// IncDead — задача отправлена в DLQ.
func (m *Metrics) IncDead() { m.tasksDead.Add(1) }

// IncConsumed — консьюмер получил сообщение из очереди (rate() = скорость потребления).
func (m *Metrics) IncConsumed() { m.consumed.Add(1) }

// ObserveProcessing — наблюдение времени обработки задачи.
func (m *Metrics) ObserveProcessing(d time.Duration) {
	sec := d.Seconds()
	m.processCount.Add(1)
	m.processSumNs.Add(d.Nanoseconds())
	m.histMu.Lock()
	idx := len(m.histBuckets)
	for i, b := range m.histBuckets {
		if sec <= b {
			idx = i
			break
		}
	}
	m.histCounts[idx]++
	m.histMu.Unlock()
}

// QueueStat — снимок счётчиков очереди.
type QueueStat struct {
	Queue     string
	Messages  int
	Consumers int
	Unacked   int // неподтверждённые сообщения (в обработке у консьюмеров)
}

// QueueSnapshot — последний снимок очередей (обновляется консьюмером).
type QueueSnapshot struct {
	mu    sync.Mutex
	stats map[string]QueueStat
}

// NewQueueSnapshot — конструктор.
func NewQueueSnapshot() *QueueSnapshot {
	return &QueueSnapshot{stats: map[string]QueueStat{}}
}

// Set — обновить счётчики очереди.
func (q *QueueSnapshot) Set(s QueueStat) {
	q.mu.Lock()
	q.stats[s.Queue] = s
	q.mu.Unlock()
}

// Unacked — текущее число неподтверждённых сообщений очереди (для консьюмера).
func (q *QueueSnapshot) Unacked(queue string) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.stats[queue].Unacked
}

// SetUnacked — обновить только число неподтверждённых сообщений очереди
// (сохраняя сообщения/консьюмеров из последнего QueueInspect).
func (q *QueueSnapshot) SetUnacked(queue string, unacked int) {
	q.mu.Lock()
	s := q.stats[queue]
	s.Queue = queue
	s.Unacked = unacked
	q.stats[queue] = s
	q.mu.Unlock()
}

// WritePrometheus — текстовый формат Prometheus.
func (m *Metrics) WritePrometheus(w *strings.Builder, qs *QueueSnapshot) {
	writeGauge := func(name, help string, v int64) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, v)
	}
	writeCounter := func(name, help string, v int64) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	writeCounter("impedance_tasks_created_total", "Число созданных задач импеданса", m.tasksCreated.Load())
	writeCounter("impedance_tasks_done_total", "Число успешно завершённых задач", m.tasksDone.Load())
	writeCounter("impedance_tasks_failed_total", "Число проваленных задач", m.tasksFailed.Load())
	writeCounter("impedance_tasks_retried_total", "Число повторных попыток обработки", m.tasksRetry.Load())
	writeCounter("impedance_tasks_dead_total", "Число задач, отправленных в DLQ", m.tasksDead.Load())
	writeCounter("impedance_consumer_messages_total", "Число сообщений, полученных консьюмером (rate = скорость потребления)", m.consumed.Load())
	_ = writeGauge

	m.histMu.Lock()
	cnt := m.processCount.Load()
	sum := float64(m.processSumNs.Load()) / 1e9
	fmt.Fprintf(w, "# HELP impedance_consumer_processing_seconds Время обработки задачи консьюмером\n# TYPE impedance_consumer_processing_seconds histogram\n")
	cum := int64(0)
	for i, b := range m.histBuckets {
		cum += m.histCounts[i]
		fmt.Fprintf(w, "impedance_consumer_processing_seconds_bucket{le=\"%g\"} %d\n", b, cum)
	}
	cum += m.histCounts[len(m.histBuckets)]
	fmt.Fprintf(w, "impedance_consumer_processing_seconds_bucket{le=\"+Inf\"} %d\n", cum)
	fmt.Fprintf(w, "impedance_consumer_processing_seconds_count %d\nimpedance_consumer_processing_seconds_sum %g\n", cnt, sum)
	m.histMu.Unlock()

	if qs != nil {
		qs.mu.Lock()
		names := make([]string, 0, len(qs.stats))
		for k := range qs.stats {
			names = append(names, k)
		}
		sort.Strings(names)
		fmt.Fprintf(w, "# HELP impedance_queue_messages Сообщений в очереди\n# TYPE impedance_queue_messages gauge\n")
		for _, n := range names {
			s := qs.stats[n]
			fmt.Fprintf(w, "impedance_queue_messages{queue=%q} %d\n", s.Queue, s.Messages)
		}
		fmt.Fprintf(w, "# HELP impedance_queue_consumers Консьюмеров очереди\n# TYPE impedance_queue_consumers gauge\n")
		for _, n := range names {
			s := qs.stats[n]
			fmt.Fprintf(w, "impedance_queue_consumers{queue=%q} %d\n", s.Queue, s.Consumers)
		}
		fmt.Fprintf(w, "# HELP impedance_queue_unacked Неподтверждённых сообщений в очереди\n# TYPE impedance_queue_unacked gauge\n")
		for _, n := range names {
			s := qs.stats[n]
			fmt.Fprintf(w, "impedance_queue_unacked{queue=%q} %d\n", s.Queue, s.Unacked)
		}
		qs.mu.Unlock()
	}
}

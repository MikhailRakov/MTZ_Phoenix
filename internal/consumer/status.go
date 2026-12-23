package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
)

const (
	stageTotal        = 5
	heartbeatInterval = 30 * time.Second
)

const (
	stageQueued      = "queued"
	stageValidating  = "validating"
	stageDownloading = "downloading"
	stageConverting  = "converting"
	stageUploading   = "uploading"
	stageCompleted   = "completed"
	stageFailed      = "failed"
)

const (
	statusQueued    = "queued"
	statusRunning   = "running"
	statusCompleted = "completed"
	statusFailed    = "failed"
)

// StatusPayload — общий с MTZ_S контракт status.json.
type StatusPayload struct {
	UserID        string `json:"user_id"`
	SolutionID    string `json:"solution_id"`
	TaskID        string `json:"task_id,omitempty"`
	Stage         string `json:"stage"`
	StageIndex    int    `json:"stage_index"`
	StageTotal    int    `json:"stage_total"`
	Status        string `json:"status"`
	Message       string `json:"message,omitempty"`
	Error         string `json:"error,omitempty"`
	WillRetry     bool   `json:"will_retry"`
	ResultKey     string `json:"result_key,omitempty"`
	ResultVersion string `json:"result_version,omitempty"`
	StartedAt     string `json:"started_at"`
	UpdatedAt     string `json:"updated_at"`
}

type reporter struct {
	store  Store
	key    string
	log    *logrus.Entry
	mu     sync.RWMutex
	putMu  sync.Mutex
	status StatusPayload
}

func newReporter(store Store, msg Message, logger *logrus.Entry) *reporter {
	now := time.Now().UTC().Format(time.RFC3339)
	return &reporter{
		store: store,
		key:   msg.StatusKey(),
		log:   logger,
		status: StatusPayload{
			UserID:     msg.UserID,
			SolutionID: msg.SolutionID,
			TaskID:     msg.TaskID,
			Stage:      stageQueued,
			StageIndex: 0,
			StageTotal: stageTotal,
			Status:     statusQueued,
			StartedAt:  now,
		},
	}
}

func (r *reporter) setStage(ctx context.Context, stage string, index int, message string) {
	r.mu.Lock()
	r.status.Stage = stage
	r.status.StageIndex = index
	r.status.Status = statusRunning
	r.status.Message = message
	r.status.Error = ""
	r.status.WillRetry = false
	r.mu.Unlock()
	if err := r.write(ctx); err != nil {
		r.log.Warnf("phoenix consumer: не удалось обновить status.json (%s): %v", stage, err)
	}
}

func (r *reporter) queuedRetry(ctx context.Context, cause error) error {
	r.mu.Lock()
	r.status.Stage = stageQueued
	r.status.StageIndex = 0
	r.status.Status = statusQueued
	r.status.Message = "Временная ошибка; задача будет повторена"
	r.status.Error = cause.Error()
	r.status.WillRetry = true
	r.mu.Unlock()
	return r.write(ctx)
}

func (r *reporter) fail(ctx context.Context, cause error, willRetry bool) error {
	r.mu.Lock()
	r.status.Stage = stageFailed
	r.status.StageIndex = stageTotal
	r.status.Status = statusFailed
	r.status.Message = "Не удалось преобразовать данные Phoenix"
	r.status.Error = cause.Error()
	r.status.WillRetry = willRetry
	r.mu.Unlock()
	return r.write(ctx)
}

func (r *reporter) complete(ctx context.Context, resultKey string) error {
	r.mu.Lock()
	r.status.Stage = stageCompleted
	r.status.StageIndex = stageTotal
	r.status.Status = statusCompleted
	r.status.Message = "Profiles.dat готов"
	r.status.Error = ""
	r.status.WillRetry = false
	r.status.ResultKey = resultKey
	r.mu.Unlock()
	return r.write(ctx)
}

// startHeartbeat запускает периодическую перезапись updated_at. Возвращённая
// функция останавливает goroutine и дожидается её завершения.
func (r *reporter) startHeartbeat(ctx context.Context) func() {
	hbCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				if err := r.write(hbCtx); err != nil && hbCtx.Err() == nil {
					r.log.Warnf("phoenix consumer: heartbeat status.json: %v", err)
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// write сериализует PUT статуса и повторяет временные ошибки S3. Несколько
// одновременных PUT в один ключ S3-совместимые хранилища могут отклонять 409
// OperationAborted, поэтому heartbeat и переходы стадий не должны идти
// параллельно.
func (r *reporter) write(ctx context.Context) error {
	r.putMu.Lock()
	defer r.putMu.Unlock()

	r.mu.RLock()
	payload := r.status
	r.mu.RUnlock()
	payload.UpdatedAt = time.Now().UTC().Format(time.RFC3339)

	body, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("сериализация status.json: %w", err)
	}

	pauses := []time.Duration{0, time.Second, 2 * time.Second, 4 * time.Second}
	var lastErr error
	for i, pause := range pauses {
		if pause > 0 {
			timer := time.NewTimer(pause)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		attemptCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		lastErr = r.store.PutObject(attemptCtx, r.key, body, "application/json", "no-cache")
		cancel()
		if lastErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if i < len(pauses)-1 {
			r.log.Debugf("phoenix consumer: повтор записи status.json после ошибки: %v", lastErr)
		}
	}
	return fmt.Errorf("запись status.json: %w", lastErr)
}

func readStatus(data []byte) (StatusPayload, error) {
	var status StatusPayload
	if err := json.Unmarshal(data, &status); err != nil {
		return StatusPayload{}, fmt.Errorf("разбор status.json: %w", err)
	}
	return status, nil
}

func parseStatusTime(v string) time.Time {
	t, _ := time.Parse(time.RFC3339, v)
	return t
}

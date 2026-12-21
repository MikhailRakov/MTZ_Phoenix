// Package api — HTTP-хендлеры API-сервиса задач импеданса (cmd/api).
//
// Маршруты (net/http ServeMux с method patterns, Go 1.22+):
//
//	POST   /api/impedance/tasks                     — создать задачу (JSON-сообщение или multipart-загрузка архива)
//	GET    /api/impedance/tasks/{task_id}           — статус задачи
//	GET    /api/impedance/tasks/{task_id}/result    — результат (Profiles.dat + тензоры станций)
//	POST   /api/impedance/tasks/{task_id}/complete  — callback о завершении (с секретом)
//	GET    /api/impedance/tasks/{task_id}/events    — SSE-поток смены статуса
//	GET    /healthz                                 — проверка живости
//	GET    /api/impedance/metrics                   — метрики Prometheus
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"mtz_phoenix/internal/config"
	"mtz_phoenix/internal/impjob"
	"mtz_phoenix/internal/impstore"

	"github.com/sirupsen/logrus"
)

// Publisher — интерфейс публикации задач (rabbitmq.ConfirmModePublisher).
type Publisher interface {
	PublishTask(ctx context.Context, body []byte, taskID string) error
	PublishEvent(ctx context.Context, taskID, status string, extra map[string]any) error
	Close() error
}

// Server — HTTP-сервер API.
type Server struct {
	Cfg     config.Config
	Store   *impstore.FileStore
	Pub     Publisher
	Logger  *logrus.Logger
	Metrics *Metrics
	Queue   *QueueSnapshot
	Now     func() time.Time

	eventsMu sync.Mutex
	events   map[string][]chan string // task_id → подписчики SSE (статусы)
}

// NewServer — конструктор.
func NewServer(cfg config.Config, store *impstore.FileStore, pub Publisher, logger *logrus.Logger) *Server {
	return &Server{
		Cfg: cfg, Store: store, Pub: pub, Logger: logger,
		Metrics: NewMetrics(), Queue: NewQueueSnapshot(), Now: time.Now,
		events: map[string][]chan string{},
	}
}

// Handler возвращает HTTP-обработчик со всеми маршрутами.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /api/impedance/metrics", s.handleMetrics)
	mux.HandleFunc("POST /api/impedance/tasks", s.handleCreateTask)
	mux.HandleFunc("GET /api/impedance/tasks/{task_id}", s.handleGetTask)
	mux.HandleFunc("GET /api/impedance/tasks/{task_id}/result", s.handleGetResult)
	mux.HandleFunc("POST /api/impedance/tasks/{task_id}/complete", s.handleComplete)
	mux.HandleFunc("GET /api/impedance/tasks/{task_id}/events", s.handleEvents)
	return s.withLogging(s.withCORS(mux))
}

func (s *Server) withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Callback-Secret")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		if s.Logger != nil {
			s.Logger.Debugf("%s %s (%.1f мс)", r.Method, r.URL.Path, float64(time.Since(start).Microseconds())/1000)
		}
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "mtz-impedance-api"})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	var sb strings.Builder
	s.Metrics.WritePrometheus(&sb, s.Queue)
	_, _ = io.WriteString(w, sb.String())
}

func newTaskID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("t-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

type createRequest struct {
	TaskID      string        `json:"task_id"`
	InputPath   string        `json:"input_path"`
	Params      impjob.Params `json:"params"`
	CallbackURL string        `json:"callback_url"`
}

// handleCreateTask принимает задачу:
//   - application/json: {task_id?, input_path, params, callback_url};
//   - multipart/form-data: файл archive (или любое поле file) + поля params/input_path/callback_url.
//
// Сырые данные, загруженные multipart, сохраняются в STORAGE_DIR/uploads/<task_id>/...
func (s *Server) handleCreateTask(w http.ResponseWriter, r *http.Request) {
	ct := r.Header.Get("Content-Type")
	var req createRequest
	var savedPath, savedName string
	if strings.HasPrefix(ct, "multipart/form-data") {
		if err := r.ParseMultipartForm(32 << 20); err != nil {
			writeErr(w, http.StatusBadRequest, "не удалось разобрать multipart: "+err.Error())
			return
		}
		file, fh, err := r.FormFile("file")
		if err != nil {
			file, fh, err = r.FormFile("archive")
		}
		if err != nil {
			writeErr(w, http.StatusBadRequest, "нужен файл в поле file/archive")
			return
		}
		defer file.Close()
		if s.Cfg.MaxUploadMB > 0 && fh.Size > s.Cfg.MaxUploadMB<<20 {
			writeErr(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("файл больше %d МБ", s.Cfg.MaxUploadMB))
			return
		}
		if req.Params, err = parseParamsForm(r); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		req.InputPath = r.FormValue("input_path")
		req.CallbackURL = r.FormValue("callback_url")
		req.TaskID = r.FormValue("task_id")
		if req.TaskID == "" {
			req.TaskID = newTaskID()
		}
		if !impstore.ValidID(req.TaskID) {
			writeErr(w, http.StatusBadRequest, "некорректный task_id")
			return
		}
		dir := filepath.Join(s.Store.UploadsDir(), req.TaskID)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			writeErr(w, http.StatusInternalServerError, "не удалось создать каталог загрузки: "+err.Error())
			return
		}
		safeName := filepath.Base(fh.Filename)
		if safeName == "" || safeName == "." || safeName == "/" {
			safeName = "archive.bin"
		}
		savedPath = filepath.Join(dir, safeName)
		dst, err := os.Create(savedPath)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "не удалось сохранить файл: "+err.Error())
			return
		}
		n, err := io.Copy(dst, file)
		closeErr := dst.Close()
		if err != nil || closeErr != nil {
			_ = os.Remove(savedPath)
			writeErr(w, http.StatusInternalServerError, "ошибка записи файла")
			return
		}
		if n == 0 {
			_ = os.Remove(savedPath)
			writeErr(w, http.StatusBadRequest, "пустой файл")
			return
		}
		savedName = safeName
		req.InputPath = savedPath
		if req.TaskID == "" {
			req.TaskID = newTaskID()
		}
	} else {
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "некорректный JSON: "+err.Error())
			return
		}
		if req.TaskID == "" {
			req.TaskID = newTaskID()
		}
	}
	if !impstore.ValidID(req.TaskID) {
		writeErr(w, http.StatusBadRequest, "некорректный task_id")
		return
	}
	if strings.TrimSpace(req.InputPath) == "" {
		writeErr(w, http.StatusBadRequest, "пустой input_path")
		return
	}
	// s3://bucket/key — проверяем синтаксис сразу, чтобы клиент получил 400, а не
	// задачу, которая упадёт на консьюмере.
	if strings.HasPrefix(req.InputPath, "s3://") {
		if _, _, err := impjob.ParseS3Path(req.InputPath, s.Cfg.S3Bucket); err != nil {
			writeErr(w, http.StatusBadRequest, strings.TrimPrefix(err.Error(), "impjob: permanent error: "))
			return
		}
		if !s.Cfg.S3Enabled() {
			writeErr(w, http.StatusBadRequest, "S3 не настроен: задайте AWS_S3_ENDPOINT, AWS_S3_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY")
			return
		}
	}
	if err := req.Params.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, strings.TrimPrefix(err.Error(), "impjob: permanent error: "))
		return
	}
	if req.Params.SamplingRate == 0 {
		req.Params.SamplingRate = 150 // значение по умолчанию для legacy .TS4/.td_150
	}
	now := s.Now().UTC()
	// task_id может быть задан клиентом (идемпотентность) — тогда создаём без ошибки конфликта.
	task := &impstore.Task{
		TaskID: req.TaskID, Status: impstore.StatusPending, InputName: savedName,
		InputPath: req.InputPath, Params: paramsMap(req.Params), CallbackURL: req.CallbackURL,
		CreatedAt: now, UpdatedAt: now,
	}
	existing, err := s.Store.Get(r.Context(), req.TaskID)
	if err == nil && existing != nil {
		// повторный POST с тем же task_id: если задача done/failed — возвращаем её как есть (идемпотентно)
		if existing.Status == impstore.StatusDone || existing.Status == impstore.StatusFailed {
			writeJSON(w, http.StatusOK, existing)
			return
		}
		task = existing
	} else {
		if err := s.Store.Create(r.Context(), task); err != nil && !errors.Is(err, impstore.ErrConflict) {
			s.Logger.Errorf("создание задачи %s: %v", req.TaskID, err)
			writeErr(w, http.StatusInternalServerError, "не удалось сохранить задачу")
			return
		}
	}
	msg := impjob.Message{TaskID: req.TaskID, InputPath: req.InputPath, Params: req.Params, CallbackURL: req.CallbackURL}
	body, err := impjob.EncodeMessage(msg)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "сериализация сообщения: "+err.Error())
		return
	}
	if s.Pub != nil {
		if err := s.Pub.PublishTask(r.Context(), body, req.TaskID); err != nil {
			// задача сохранена как pending; сообщение не ушло — вернём 503, клиент может повторить
			s.Logger.Errorf("публикация задачи %s: %v", req.TaskID, err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "не удалось поставить задачу в очередь: " + err.Error(), "task_id": req.TaskID, "status": impstore.StatusPending})
			return
		}
	}
	s.Metrics.IncTasksCreated()
	s.publishEvent(r.Context(), req.TaskID, impstore.StatusPending)
	writeJSON(w, http.StatusCreated, task.Clone())
}

func paramsMap(p impjob.Params) map[string]any {
	m := map[string]any{}
	if p.SamplingRate != 0 {
		m["sampling_rate"] = p.SamplingRate
	}
	if p.NotchFreq != 0 {
		m["notch_freq"] = p.NotchFreq
	}
	if p.SegmentLength != 0 {
		m["segment_length"] = p.SegmentLength
	}
	if p.RobustMethod != "" {
		m["robust_method"] = p.RobustMethod
	}
	if p.Overlap != nil {
		m["overlap"] = *p.Overlap
	}
	if p.Rotation != 0 {
		m["rotation"] = p.Rotation
	}
	if len(p.Stations) > 0 {
		m["stations"] = p.Stations
	}
	if p.Header != "" {
		m["header"] = p.Header
	}
	return m
}

func parseParamsForm(r *http.Request) (impjob.Params, error) {
	var p impjob.Params
	if v := r.FormValue("params"); v != "" {
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, fmt.Errorf("некорректный JSON params: %w", err)
		}
		return p, nil
	}
	if v := r.FormValue("sampling_rate"); v != "" {
		if _, err := fmt.Sscanf(v, "%g", &p.SamplingRate); err != nil {
			return p, fmt.Errorf("некорректный sampling_rate: %q", v)
		}
	}
	if v := r.FormValue("notch_freq"); v != "" {
		if _, err := fmt.Sscanf(v, "%g", &p.NotchFreq); err != nil {
			return p, fmt.Errorf("некорректный notch_freq: %q", v)
		}
	}
	if v := r.FormValue("segment_length"); v != "" {
		if _, err := fmt.Sscanf(v, "%d", &p.SegmentLength); err != nil {
			return p, fmt.Errorf("некорректный segment_length: %q", v)
		}
	}
	p.RobustMethod = r.FormValue("robust_method")
	if v := r.FormValue("rotation"); v != "" {
		_, _ = fmt.Sscanf(v, "%g", &p.Rotation)
	}
	if v := r.FormValue("overlap"); v != "" {
		var ov float64
		if _, err := fmt.Sscanf(v, "%g", &ov); err == nil {
			p.Overlap = &ov
		}
	}
	return p, nil
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("task_id")
	if !impstore.ValidID(id) {
		writeErr(w, http.StatusBadRequest, "некорректный task_id")
		return
	}
	task, err := s.Store.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, impstore.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "задача не найдена")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) handleGetResult(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("task_id")
	if !impstore.ValidID(id) {
		writeErr(w, http.StatusBadRequest, "некорректный task_id")
		return
	}
	task, err := s.Store.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, impstore.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "задача не найдена")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	switch task.Status {
	case impstore.StatusDone:
		data, err := s.Store.LoadResult(r.Context(), id)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "результат не найден в хранилище: "+err.Error())
			return
		}
		if r.URL.Query().Get("format") == "profiles" {
			var res struct {
				ProfilesDat string `json:"profiles_dat"`
			}
			if err := json.Unmarshal(data, &res); err == nil && res.ProfilesDat != "" {
				w.Header().Set("Content-Type", "text/plain; charset=utf-8")
				w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s_Profiles.dat"`, id))
				_, _ = io.WriteString(w, res.ProfilesDat)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	case impstore.StatusFailed:
		writeJSON(w, http.StatusConflict, map[string]any{"error": task.Error, "status": task.Status, "task_id": id})
	default:
		writeJSON(w, http.StatusConflict, map[string]any{"error": "результат ещё не готов", "status": task.Status, "task_id": id})
	}
}

// handleComplete — callback от внешней системы (или внутренний). Тело:
// {"task_id": "...", "status": "done|failed", "summary": "...", "result_key": "..."}
// Если CALLBACK_SECRET задан — требуется заголовок X-Callback-Secret.
func (s *Server) handleComplete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("task_id")
	if !impstore.ValidID(id) {
		writeErr(w, http.StatusBadRequest, "некорректный task_id")
		return
	}
	if s.Cfg.CallbackSecret != "" && r.Header.Get("X-Callback-Secret") != s.Cfg.CallbackSecret {
		writeErr(w, http.StatusUnauthorized, "неверный секрет callback")
		return
	}
	var body struct {
		Status    string `json:"status"`
		Error     string `json:"error"`
		Summary   string `json:"summary"`
		ResultKey string `json:"result_key"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "некорректный JSON: "+err.Error())
		return
	}
	status := body.Status
	if status != impstore.StatusDone && status != impstore.StatusFailed {
		writeErr(w, http.StatusBadRequest, "status должен быть done|failed")
		return
	}
	updated, err := s.Store.Update(r.Context(), id, func(t *impstore.Task) error {
		t.Status = status
		t.Error = body.Error
		if body.ResultKey != "" {
			t.ResultKey = body.ResultKey
		}
		now := s.Now().UTC()
		t.CompletedAt = &now
		return nil
	})
	if err != nil {
		if errors.Is(err, impstore.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "задача не найдена")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.publishEvent(r.Context(), id, status)
	s.Metrics.IncTaskStatus(status)
	writeJSON(w, http.StatusOK, updated)
}

// handleEvents — SSE-поток смены статуса задачи: события "status" с JSON задачи
// при каждой смене + текущий статус на старте.
func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("task_id")
	if !impstore.ValidID(id) {
		writeErr(w, http.StatusBadRequest, "некорректный task_id")
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "SSE не поддерживается")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	task, err := s.Store.Get(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusNotFound, "задача не найдена")
		return
	}
	send := func(t *impstore.Task) bool {
		b, err := json.Marshal(t)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "event: status\ndata: %s\n\n", b); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}
	if !send(task) {
		return
	}
	if task.Status == impstore.StatusDone || task.Status == impstore.StatusFailed {
		return
	}
	ch := make(chan string, 4)
	s.eventsMu.Lock()
	s.events[id] = append(s.events[id], ch)
	s.eventsMu.Unlock()
	defer func() {
		s.eventsMu.Lock()
		subs := s.events[id]
		for i, c := range subs {
			if c == ch {
				subs = append(subs[:i], subs[i+1:]...)
				break
			}
		}
		if len(subs) == 0 {
			delete(s.events, id)
		} else {
			s.events[id] = subs
		}
		s.eventsMu.Unlock()
	}()
	// Пока статус не финальный — ждём события или таймаут (просим клиента переподключиться).
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			// heartbeat + перечитывание статуса (задачи могут менять консьюмеры)
			if t, err := s.Store.Get(r.Context(), id); err == nil {
				if !send(t) {
					return
				}
				if t.Status == impstore.StatusDone || t.Status == impstore.StatusFailed {
					return
				}
			}
		case status := <-ch:
			t, err := s.Store.Get(r.Context(), id)
			if err != nil {
				return
			}
			if !send(t) {
				return
			}
			if status == impstore.StatusDone || status == impstore.StatusFailed {
				return
			}
		}
	}
}

func (s *Server) publishEvent(ctx context.Context, taskID, status string) {
	s.eventsMu.Lock()
	subs := append([]chan string(nil), s.events[taskID]...)
	s.eventsMu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- status:
		default:
		}
	}
	if s.Pub != nil {
		_ = s.Pub.PublishEvent(ctx, taskID, status, nil)
	}
}

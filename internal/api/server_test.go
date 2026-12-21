package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"mtz_phoenix/internal/config"
	"mtz_phoenix/internal/impjob"
	"mtz_phoenix/internal/impstore"

	"github.com/sirupsen/logrus"
)

type fakePub struct {
	mu       sync.Mutex
	tasks    [][]byte
	ids      []string
	events   []string
	failTask bool
}

func (f *fakePub) PublishTask(ctx context.Context, body []byte, taskID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failTask {
		return io.ErrUnexpectedEOF
	}
	f.tasks = append(f.tasks, append([]byte(nil), body...))
	f.ids = append(f.ids, taskID)
	return nil
}
func (f *fakePub) PublishEvent(ctx context.Context, taskID, status string, extra map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, taskID+":"+status)
	return nil
}
func (f *fakePub) Close() error { return nil }

func testServer(t *testing.T) (*Server, *fakePub, *impstore.FileStore) {
	t.Helper()
	store, err := impstore.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	cfg := config.Parse(func(string) string { return "" })
	pub := &fakePub{}
	s := NewServer(cfg, store, pub, logger)
	return s, pub, store
}

func doJSON(t *testing.T, h http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, r)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func TestCreateTaskJSONAndGet(t *testing.T) {
	s, pub, _ := testServer(t)
	h := s.Handler()
	w := doJSON(t, h, "POST", "/api/impedance/tasks", map[string]any{
		"task_id": "t-json", "input_path": "/data/d7", "params": map[string]any{"sampling_rate": 150},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("код: %d, тело: %s", w.Code, w.Body.String())
	}
	var created impstore.Task
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.TaskID != "t-json" || created.Status != impstore.StatusPending {
		t.Fatalf("ответ: %+v", created)
	}
	if len(pub.tasks) != 1 || pub.ids[0] != "t-json" {
		t.Fatalf("публикации: %v", pub.ids)
	}
	// Сообщение в очереди содержит task_id/input_path/params.
	var msg map[string]any
	if err := json.Unmarshal(pub.tasks[0], &msg); err != nil {
		t.Fatal(err)
	}
	if msg["task_id"] != "t-json" || msg["input_path"] != "/data/d7" {
		t.Fatalf("сообщение очереди: %s", pub.tasks[0])
	}
	// GET статус.
	w = doJSON(t, h, "GET", "/api/impedance/tasks/t-json", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("GET: %d", w.Code)
	}
	// GET отсутствующей.
	w = doJSON(t, h, "GET", "/api/impedance/tasks/nope", nil)
	if w.Code != http.StatusNotFound {
		t.Fatalf("GET nope: %d", w.Code)
	}
}

func TestCreateTaskValidationErrors(t *testing.T) {
	s, pub, _ := testServer(t)
	h := s.Handler()
	cases := []struct {
		name string
		body map[string]any
	}{
		{"пустой input_path", map[string]any{"task_id": "v1"}},
		{"некорректный task_id", map[string]any{"task_id": "../x", "input_path": "/a"}},
		{"segment_length не степень 2", map[string]any{"task_id": "v2", "input_path": "/a", "params": map[string]any{"segment_length": 1000}}},
		{"robust_method", map[string]any{"task_id": "v3", "input_path": "/a", "params": map[string]any{"robust_method": "l1"}}},
		{"отрицательный sampling_rate", map[string]any{"task_id": "v4", "input_path": "/a", "params": map[string]any{"sampling_rate": -5}}},
	}
	for _, c := range cases {
		w := doJSON(t, h, "POST", "/api/impedance/tasks", c.body)
		if w.Code != http.StatusBadRequest {
			t.Errorf("%s: код %d, ожидалось 400 (тело %s)", c.name, w.Code, w.Body.String())
		}
	}
	if len(pub.tasks) != 0 {
		t.Fatalf("при ошибках валидации ничего не должно публиковаться: %v", pub.ids)
	}
}

func TestCreateTaskMultipart(t *testing.T) {
	s, pub, store := testServer(t)
	h := s.Handler()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, _ := mw.CreateFormFile("file", "archive.zip")
	_, _ = fw.Write([]byte("данные архива"))
	_ = mw.WriteField("sampling_rate", "150")
	_ = mw.WriteField("segment_length", "4096")
	_ = mw.WriteField("task_id", "mp-1")
	_ = mw.Close()
	req := httptest.NewRequest("POST", "/api/impedance/tasks", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("multipart: %d, тело: %s", w.Code, w.Body.String())
	}
	if len(pub.tasks) != 1 {
		t.Fatalf("нет публикации: %v", pub.ids)
	}
	saved := filepath.Join(store.UploadsDir(), "mp-1", "archive.zip")
	if data, err := os.ReadFile(saved); err != nil || string(data) != "данные архива" {
		t.Fatalf("сохранённый файл: %v, %q", err, data)
	}
	// GET /result пока pending → 409.
	w = doJSON(t, h, "GET", "/api/impedance/tasks/mp-1/result", nil)
	if w.Code != http.StatusConflict {
		t.Fatalf("result pending: %d", w.Code)
	}
}

func TestCreateTaskIdempotentDone(t *testing.T) {
	s, pub, store := testServer(t)
	h := s.Handler()
	ctx := context.Background()
	if err := store.Create(ctx, &impstore.Task{TaskID: "done-1", Status: impstore.StatusDone}); err != nil {
		t.Fatal(err)
	}
	w := doJSON(t, h, "POST", "/api/impedance/tasks", map[string]any{"task_id": "done-1", "input_path": "/a"})
	if w.Code != http.StatusOK {
		t.Fatalf("идемпотентный POST: %d, тело: %s", w.Code, w.Body.String())
	}
	if len(pub.tasks) != 0 {
		t.Fatalf("завершённая задача не должна публиковаться повторно: %v", pub.ids)
	}
}

func TestPublishFailureReturns503(t *testing.T) {
	s, pub, _ := testServer(t)
	pub.failTask = true
	h := s.Handler()
	w := doJSON(t, h, "POST", "/api/impedance/tasks", map[string]any{"task_id": "fail-1", "input_path": "/a"})
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("код: %d, тело: %s", w.Code, w.Body.String())
	}
	var body map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &body)
	if body["task_id"] != "fail-1" || body["status"] != "pending" {
		t.Fatalf("тело: %s", w.Body.String())
	}
}

func TestGetResultProfilesFormat(t *testing.T) {
	s, _, store := testServer(t)
	h := s.Handler()
	ctx := context.Background()
	if err := store.Create(ctx, &impstore.Task{TaskID: "res-1", Status: impstore.StatusDone}); err != nil {
		t.Fatal(err)
	}
	payload := map[string]any{"task_id": "res-1", "status": "done", "profiles_dat": "> Full_Impedance\n1.0 A 0 0 0 0 0 ZXX 1 2 3\n"}
	if _, err := store.SaveResult(ctx, "res-1", mustJSON(t, payload)); err != nil {
		t.Fatal(err)
	}
	w := doJSON(t, h, "GET", "/api/impedance/tasks/res-1/result", nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "Full_Impedance") {
		t.Fatalf("JSON result: %d %s", w.Code, w.Body.String())
	}
	w = doJSON(t, h, "GET", "/api/impedance/tasks/res-1/result?format=profiles", nil)
	if w.Code != http.StatusOK || w.Body.String() != payload["profiles_dat"] {
		t.Fatalf("profiles format: %d %q", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("content-type: %q", ct)
	}
	// failed → 409 с ошибкой.
	if err := store.Create(ctx, &impstore.Task{TaskID: "res-fail", Status: impstore.StatusFailed, Error: "битые данные"}); err != nil {
		t.Fatal(err)
	}
	w = doJSON(t, h, "GET", "/api/impedance/tasks/res-fail/result", nil)
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "битые данные") {
		t.Fatalf("failed result: %d %s", w.Code, w.Body.String())
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCompleteCallbackSecret(t *testing.T) {
	s, _, store := testServer(t)
	s.Cfg.CallbackSecret = "секрет"
	h := s.Handler()
	ctx := context.Background()
	if err := store.Create(ctx, &impstore.Task{TaskID: "cb-1", Status: impstore.StatusProcessing}); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]any{"status": "done", "summary": "ok", "result_key": "results/cb-1.json"})
	req := httptest.NewRequest("POST", "/api/impedance/tasks/cb-1/complete", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("без секрета: %d", w.Code)
	}
	req = httptest.NewRequest("POST", "/api/impedance/tasks/cb-1/complete", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Callback-Secret", "секрет")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("с секретом: %d, тело: %s", w.Code, w.Body.String())
	}
	task, _ := store.Get(ctx, "cb-1")
	if task.Status != impstore.StatusDone || task.ResultKey != "results/cb-1.json" {
		t.Fatalf("задача после callback: %+v", task)
	}
	// неверный статус.
	bad, _ := json.Marshal(map[string]any{"status": "weird"})
	req = httptest.NewRequest("POST", "/api/impedance/tasks/cb-1/complete", bytes.NewReader(bad))
	req.Header.Set("X-Callback-Secret", "секрет")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("неверный статус: %d", w.Code)
	}
}

func TestSSEEvents(t *testing.T) {
	s, _, store := testServer(t)
	h := s.Handler()
	ctx := context.Background()
	if err := store.Create(ctx, &impstore.Task{TaskID: "sse-1", Status: impstore.StatusPending}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()

	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(reqCtx, "GET", ts.URL+"/api/impedance/tasks/sse-1/events", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("content-type SSE: %q", ct)
	}
	// Читаем первое событие (текущий статус).
	buf := make([]byte, 4096)
	n, err := resp.Body.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(buf[:n]), "event: status") || !strings.Contains(string(buf[:n]), "pending") {
		t.Fatalf("первое событие: %s", buf[:n])
	}
	// Меняем статус и публикуем событие — поток должен отдать done и закрыться.
	_, _ = store.Update(ctx, "sse-1", func(tk *impstore.Task) error { tk.Status = impstore.StatusDone; return nil })
	s.publishEvent(ctx, "sse-1", impstore.StatusDone)
	var rest bytes.Buffer
	_, _ = io.Copy(&rest, resp.Body)
	if !strings.Contains(rest.String(), "done") {
		t.Fatalf("событие done не получено: %q", rest.String())
	}
}

func TestMetricsEndpoint(t *testing.T) {
	s, _, _ := testServer(t)
	h := s.Handler()
	w := doJSON(t, h, "GET", "/api/impedance/metrics", nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "impedance_tasks_created_total") {
		t.Fatalf("metrics: %d %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "impedance_consumer_processing_seconds_bucket") {
		t.Fatalf("нет гистограммы: %s", w.Body.String())
	}
}

func TestHealthzAndCORS(t *testing.T) {
	s, _, _ := testServer(t)
	h := s.Handler()
	w := doJSON(t, h, "GET", "/healthz", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("healthz: %d", w.Code)
	}
	req := httptest.NewRequest("OPTIONS", "/api/impedance/tasks", nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNoContent || rr.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("CORS preflight: %d %v", rr.Code, rr.Header())
	}
}

// S3 input_path: без настроек S3 — 400 сразу (задача не создаётся).
func TestCreateTaskS3NotConfigured(t *testing.T) {
	s, _, _ := testServer(t)
	h := s.Handler()
	w := doJSON(t, h, "POST", "/api/impedance/tasks", map[string]any{
		"task_id": "s3-1", "input_path": "s3://bucket/raw/a.zip",
	})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("код %d, ожидалось 400: %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "S3 не настроен") {
		t.Errorf("ответ: %s", w.Body.String())
	}
	// Некорректный s3-путь — тоже 400.
	s2, _, _ := testServer(t)
	h2 := s2.Handler()
	w = doJSON(t, h2, "POST", "/api/impedance/tasks", map[string]any{"input_path": "s3://bucket"})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("плохой s3-путь: код %d: %s", w.Code, w.Body.String())
	}
}

// S3 input_path: с настроенным S3 задача создаётся и публикуется.
func TestCreateTaskS3Configured(t *testing.T) {
	store, err := impstore.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	env := map[string]string{
		"AWS_S3_ENDPOINT":       "https://s3.example.test",
		"AWS_S3_REGION":         "ru-1",
		"AWS_S3_BUCKET_NAME":    "defbucket",
		"AWS_ACCESS_KEY_ID":     "key",
		"AWS_SECRET_ACCESS_KEY": "secret",
	}
	cfg := config.Parse(func(k string) string { return env[k] })
	pub := &fakePub{}
	s := NewServer(cfg, store, pub, logger)
	h := s.Handler()
	for _, path := range []string{"s3://bucket/raw/a.zip", "s3:///raw/b.zip"} {
		w := doJSON(t, h, "POST", "/api/impedance/tasks", map[string]any{"input_path": path, "task_id": "s3-" + strings.TrimPrefix(strings.ReplaceAll(path, "/", "-"), "s3:-")})
		if w.Code != http.StatusCreated {
			t.Fatalf("путь %s: код %d: %s", path, w.Code, w.Body.String())
		}
	}
	if len(pub.tasks) != 2 {
		t.Errorf("опубликовано задач: %d", len(pub.tasks))
	}
	var msg map[string]any
	if err := json.Unmarshal(pub.tasks[0], &msg); err != nil {
		t.Fatal(err)
	}
	if msg["input_path"] != "s3://bucket/raw/a.zip" {
		t.Errorf("input_path в сообщении: %v", msg["input_path"])
	}
}

// input_path из s3:// передаётся в сообщение без изменений, параметры сохраняются.
func TestCreateTaskS3MessageParams(t *testing.T) {
	store, err := impstore.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	env := map[string]string{
		"AWS_S3_ENDPOINT": "https://s3.example.test", "AWS_S3_REGION": "ru-1",
		"AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s", "AWS_S3_BUCKET_NAME": "b",
	}
	cfg := config.Parse(func(k string) string { return env[k] })
	pub := &fakePub{}
	s := NewServer(cfg, store, pub, logger)
	w := doJSON(t, s.Handler(), "POST", "/api/impedance/tasks", map[string]any{
		"task_id": "s3-params", "input_path": "s3://b/raw/station.zip",
		"params": map[string]any{"sampling_rate": 2400, "segment_length": 8192, "robust_method": "naive"},
	})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("неизвестный robust_method должен давать 400: %d %s", w.Code, w.Body.String())
	}
	w = doJSON(t, s.Handler(), "POST", "/api/impedance/tasks", map[string]any{
		"task_id": "s3-params", "input_path": "s3://b/raw/station.zip",
		"params": map[string]any{"sampling_rate": 2400, "segment_length": 8192, "robust_method": "ols", "overlap": 0.25},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("код %d: %s", w.Code, w.Body.String())
	}
	if len(pub.tasks) != 1 {
		t.Fatalf("опубликовано %d", len(pub.tasks))
	}
	var msg impjob.Message
	if err := json.Unmarshal(pub.tasks[0], &msg); err != nil {
		t.Fatal(err)
	}
	if msg.InputPath != "s3://b/raw/station.zip" || msg.Params.SamplingRate != 2400 ||
		msg.Params.SegmentLength != 8192 || msg.Params.RobustMethod != "ols" ||
		msg.Params.Overlap == nil || *msg.Params.Overlap != 0.25 {
		t.Errorf("сообщение: %+v", msg)
	}
}

// Метрика неподтверждённых сообщений присутствует и отражает снимок очереди.
func TestMetricsUnacked(t *testing.T) {
	s, _, _ := testServer(t)
	s.Queue.Set(QueueStat{Queue: "impedance_queue", Messages: 3, Consumers: 1})
	s.Queue.SetUnacked("impedance_queue", 2)
	w := doJSON(t, s.Handler(), "GET", "/api/impedance/metrics", nil)
	body := w.Body.String()
	if !strings.Contains(body, `impedance_queue_unacked{queue="impedance_queue"} 2`) {
		t.Errorf("нет impedance_queue_unacked: %s", body)
	}
	if !strings.Contains(body, `impedance_queue_messages{queue="impedance_queue"} 3`) {
		t.Errorf("потеряны сообщения: %s", body)
	}
}

// multipart-загрузка с S3-хранилищем: файл уходит в S3, input_path в
// сообщении очереди — s3://bucket/<prefix>/uploads/<task_id>/<name>.
func TestCreateTaskMultipartS3Store(t *testing.T) {
	var mu sync.Mutex
	objects := map[string][]byte{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			data, _ := io.ReadAll(r.Body)
			mu.Lock()
			objects[key] = data
			mu.Unlock()
			w.Header().Set("ETag", `"1"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			data, ok := objects[key]
			mu.Unlock()
			if !ok {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `<?xml version="1.0"?><Error><Code>NoSuchKey</Code></Error>`)
				return
			}
			w.Header().Set("ETag", `"1"`)
			_, _ = w.Write(data)
		}
	}))
	defer srv.Close()

	logger := logrus.New()
	logger.SetOutput(io.Discard)
	env := map[string]string{
		"AWS_S3_ENDPOINT": srv.URL, "AWS_S3_REGION": "ru-1", "AWS_S3_BUCKET_NAME": "bucket1",
		"AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s", "AWS_S3_PATH_STYLE": "1",
		"STORAGE_BACKEND": "s3", "S3_PREFIX": "imp",
	}
	cfg := config.Parse(func(k string) string { return env[k] })
	store, err := impstore.NewStore(context.Background(), cfg.StorageBackend, cfg.StorageDir, cfg.S3Prefix, cfg.S3Config())
	if err != nil {
		t.Fatal(err)
	}
	pub := &fakePub{}
	s := NewServer(cfg, store, pub, logger)
	h := s.Handler()

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, _ := mw.CreateFormFile("file", "d7.zip")
	_, _ = fw.Write([]byte("данные архива"))
	_ = mw.WriteField("task_id", "s3-mp-1")
	_ = mw.WriteField("sampling_rate", "2400")
	_ = mw.Close()
	req := httptest.NewRequest("POST", "/api/impedance/tasks", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("multipart S3: %d, тело: %s", w.Code, w.Body.String())
	}
	mu.Lock()
	blob := objects["bucket1/imp/uploads/s3-mp-1/d7.zip"]
	mu.Unlock()
	if string(blob) != "данные архива" {
		t.Fatalf("объект в S3: %q, все ключи: %v", blob, keys(objects))
	}
	if len(pub.tasks) != 1 {
		t.Fatalf("нет публикации")
	}
	var msg impjob.Message
	if err := json.Unmarshal(pub.tasks[0], &msg); err != nil {
		t.Fatal(err)
	}
	if msg.InputPath != "s3://bucket1/imp/uploads/s3-mp-1/d7.zip" || msg.Params.SamplingRate != 2400 {
		t.Errorf("сообщение: %+v", msg)
	}
	// GET задачи читает её из S3-хранилища (объект создан S3Store).
	if w := doJSON(t, h, "GET", "/api/impedance/tasks/s3-mp-1", nil); w.Code != http.StatusOK {
		t.Fatalf("GET из S3Store: %d %s", w.Code, w.Body.String())
	}
}

func keys(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

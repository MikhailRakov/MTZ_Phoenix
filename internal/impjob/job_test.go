package impjob

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mtz_phoenix/internal/impedance"
	"mtz_phoenix/internal/impstore"

	"github.com/sirupsen/logrus"
)

func testLogger() *logrus.Logger {
	l := logrus.New()
	l.SetOutput(io.Discard)
	return l
}

// realD7 — путь к реальным данным Phoenix (пропуск, если рядом нет MTZ_S).
func realD7(t *testing.T) string {
	t.Helper()
	root := filepath.Join("..", "..", "..", "MTZ_S", "MT_data_C_flash", "d", "d7")
	if _, err := os.Stat(root); err != nil {
		t.Skipf("реальные данные Phoenix недоступны: %v", err)
	}
	return root
}

func newTestProcessor(t *testing.T) (*Processor, *impstore.FileStore) {
	t.Helper()
	store, err := impstore.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p := NewProcessor(store, testLogger())
	p.Scale = DefaultImpedanceScale
	return p, store
}

func TestParamsValidate(t *testing.T) {
	bad := []Params{
		{SamplingRate: -1},
		{NotchFreq: -0.1},
		{Rotation: 400},
		{SegmentLength: 100}, // не степень двойки
		{SegmentLength: 8},   // < 16
		{RobustMethod: "l1"}, // не из whitelist
		{Overlap: ptr(-0.1)},
		{Overlap: ptr(0.99)},
	}
	for i, p := range bad {
		if err := p.Validate(); err == nil || !errors.Is(err, ErrPermanent) {
			t.Errorf("bad[%d]: ожидалась ErrPermanent, получено %v", i, err)
		}
	}
	ok := []Params{
		{},
		{SamplingRate: 150},
		{SegmentLength: 4096, RobustMethod: "mahalanobis"},
		{SegmentLength: 16, RobustMethod: "none", Rotation: -360, Overlap: ptr(0)},
		{SegmentLength: 8192, RobustMethod: "ols", Overlap: ptr(0.95)},
	}
	for i, p := range ok {
		if err := p.Validate(); err != nil {
			t.Errorf("ok[%d]: неожиданная ошибка %v", i, err)
		}
	}
}

func ptr(v float64) *float64 { return &v }

func TestMessageValidateAndDecode(t *testing.T) {
	m := Message{TaskID: "t1", InputPath: "/tmp/a.zip", Params: Params{SamplingRate: 150}}
	body, err := EncodeMessage(m)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeMessage(body)
	if err != nil {
		t.Fatal(err)
	}
	if got.TaskID != "t1" || got.Params.SamplingRate != 150 {
		t.Fatalf("декодирование: %+v", got)
	}
	if _, err := DecodeMessage([]byte("{не json")); !errors.Is(err, ErrPermanent) {
		t.Errorf("битый JSON: ожидалась ErrPermanent, получено %v", err)
	}
	if _, err := DecodeMessage([]byte(`{"task_id":"../x","input_path":"/a"}`)); !errors.Is(err, ErrPermanent) {
		t.Errorf("некорректный task_id: ожидалась ErrPermanent, получено %v", err)
	}
	if _, err := DecodeMessage([]byte(`{"task_id":"ok"}`)); !errors.Is(err, ErrPermanent) {
		t.Errorf("пустой input_path: ожидалась ErrPermanent, получено %v", err)
	}
}

// TestHandleSuccessWithArchive — успешный путь: локальный вход (zip-архив с d7) →
// обработка → статус done, результат сохранён, outcome Ack.
func TestHandleSuccessWithArchive(t *testing.T) {
	d7 := realD7(t)
	p, store := newTestProcessor(t)
	ctx := context.Background()
	msg := Message{TaskID: "ok-1", InputPath: d7, Params: Params{SamplingRate: 150}}
	out, err := p.Handle(ctx, msg)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if !out.Ack || out.Status != impstore.StatusDone || out.Retry || out.Dead {
		t.Fatalf("outcome: %+v", out)
	}
	task, err := store.Get(ctx, "ok-1")
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != impstore.StatusDone || task.ResultKey == "" || task.ResultSummary == nil {
		t.Fatalf("задача: %+v", task)
	}
	if task.ResultSummary.Stations != 3 || task.ResultSummary.Rows == 0 {
		t.Fatalf("сводка: %+v", task.ResultSummary)
	}
	data, err := store.LoadResult(ctx, "ok-1")
	if err != nil {
		t.Fatal(err)
	}
	var res Result
	if err := json.Unmarshal(data, &res); err != nil {
		t.Fatalf("результат не JSON: %v", err)
	}
	if res.ProfilesDat == "" || len(res.Used) != 3 {
		t.Fatalf("результат: used=%v, profiles len=%d", res.Used, len(res.ProfilesDat))
	}
	if len(res.Stations) != 3 || len(res.Stations[0].Periods) == 0 {
		t.Fatalf("станции результата: %+v", res.Stations)
	}
}

// TestHandleIdempotentDone — повторное сообщение по завершённой задаче: Ack без пересчёта.
func TestHandleIdempotentDone(t *testing.T) {
	d7 := realD7(t)
	p, store := newTestProcessor(t)
	ctx := context.Background()
	msg := Message{TaskID: "idem-1", InputPath: d7}
	if _, err := p.Handle(ctx, msg); err != nil {
		t.Fatal(err)
	}
	before, _ := store.Get(ctx, "idem-1")
	out, err := p.Handle(ctx, msg)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Ack || out.Status != impstore.StatusDone || out.Retry {
		t.Fatalf("повторный Handle: %+v", out)
	}
	after, _ := store.Get(ctx, "idem-1")
	if after.Attempts != before.Attempts {
		t.Fatalf("идентичное сообщение пересчитало задачу: attempts %d → %d", before.Attempts, after.Attempts)
	}
}

// TestHandleFreshProcessing — свежий processing другим воркером: Ack без работы.
func TestHandleFreshProcessing(t *testing.T) {
	p, store := newTestProcessor(t)
	ctx := context.Background()
	if err := store.Create(ctx, &impstore.Task{TaskID: "busy-1", Status: impstore.StatusProcessing}); err != nil {
		t.Fatal(err)
	}
	out, err := p.Handle(ctx, Message{TaskID: "busy-1", InputPath: "/nonexistent"})
	if err != nil {
		t.Fatal(err)
	}
	if !out.Ack || out.Status != impstore.StatusProcessing || out.Retry {
		t.Fatalf("outcome: %+v", out)
	}
}

// TestHandlePermanentError — несуществующий формат/битые данные: Ack + статус failed.
func TestHandlePermanentError(t *testing.T) {
	p, store := newTestProcessor(t)
	ctx := context.Background()
	bad := filepath.Join(t.TempDir(), "bad.zip")
	if err := os.WriteFile(bad, []byte("это не архив"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := p.Handle(ctx, Message{TaskID: "perm-1", InputPath: bad})
	if err != nil {
		t.Fatalf("Handle вернул ошибку: %v (ошибка обработана внутри)", err)
	}
	if !out.Ack || out.Status != impstore.StatusFailed || out.Retry || out.Dead {
		t.Fatalf("outcome: %+v", out)
	}
	task, _ := store.Get(ctx, "perm-1")
	if task.Status != impstore.StatusFailed || !task.PermanentErr || task.Error == "" {
		t.Fatalf("задача: %+v", task)
	}
}

// TestHandleTransientErrorAndRetry — вход не найден: Retry с задержкой, статус pending.
func TestHandleTransientErrorAndRetry(t *testing.T) {
	p, store := newTestProcessor(t)
	ctx := context.Background()
	out, err := p.Handle(ctx, Message{TaskID: "retry-1", InputPath: filepath.Join(t.TempDir(), "нет.zip")})
	if err != nil {
		t.Fatalf("Handle вернул ошибку: %v (ошибка обработана внутри)", err)
	}
	if !out.Retry || out.Ack || out.Status != impstore.StatusPending {
		t.Fatalf("outcome: %+v", out)
	}
	if out.RetryDelay != DefaultRetryDelays[0] {
		t.Fatalf("задержка: %v, ожидалось %v", out.RetryDelay, DefaultRetryDelays[0])
	}
	task, _ := store.Get(ctx, "retry-1")
	if task.Status != impstore.StatusPending || task.Attempts != 1 {
		t.Fatalf("задача: %+v", task)
	}
}

// TestHandleExhaustedRetries → Dead после MaxRetry попыток.
func TestHandleExhaustedRetries(t *testing.T) {
	p, store := newTestProcessor(t)
	p.MaxRetry = 1
	ctx := context.Background()
	out, err := p.Handle(ctx, Message{TaskID: "dead-1", InputPath: filepath.Join(t.TempDir(), "нет.zip")})
	if err != nil {
		t.Fatalf("Handle вернул ошибку: %v (ошибка обработана внутри)", err)
	}
	if !out.Dead || !out.Ack || out.Status != impstore.StatusFailed {
		t.Fatalf("outcome: %+v", out)
	}
	task, _ := store.Get(ctx, "dead-1")
	if task.Status != impstore.StatusFailed {
		t.Fatalf("задача: %+v", task)
	}
}

// TestHandleStationFilter — фильтр станций из параметров.
func TestHandleStationFilter(t *testing.T) {
	d7 := realD7(t)
	p, store := newTestProcessor(t)
	ctx := context.Background()
	msg := Message{TaskID: "filter-1", InputPath: d7, Params: Params{Stations: []string{"1332813b"}}}
	if _, err := p.Handle(ctx, msg); err != nil {
		t.Fatal(err)
	}
	task, _ := store.Get(ctx, "filter-1")
	if task.ResultSummary == nil || len(task.ResultSummary.Used) != 1 || task.ResultSummary.Used[0] != "1332813B" {
		t.Fatalf("сводка: %+v", task.ResultSummary)
	}
}

// TestHandleCoordinateOverrides — правка координат из формы доезжает до
// результата: lat/lon станции в Profiles.dat и в StationResult заменяются.
func TestHandleCoordinateOverrides(t *testing.T) {
	d7 := realD7(t)
	p, store := newTestProcessor(t)
	ctx := context.Background()
	lat, lon := 55.5, 37.25
	msg := Message{TaskID: "coord-1", InputPath: d7, Params: Params{
		Stations:            []string{"1332813A"},
		CoordinateOverrides: map[string]impedance.CoordOverride{"1332813a": {Latitude: &lat, Longitude: &lon}},
	}}
	out, err := p.Handle(ctx, msg)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if !out.Ack || out.Status != impstore.StatusDone {
		t.Fatalf("outcome: %+v", out)
	}
	data, err := store.LoadResult(ctx, "coord-1")
	if err != nil {
		t.Fatal(err)
	}
	var res Result
	if err := json.Unmarshal(data, &res); err != nil {
		t.Fatal(err)
	}
	if len(res.Stations) != 1 {
		t.Fatalf("станции: %+v", res.Stations)
	}
	st := res.Stations[0]
	if st.Lat != lat || st.Lon != lon {
		t.Fatalf("координаты станции не применены: lat=%v lon=%v", st.Lat, st.Lon)
	}
	if !strings.Contains(res.ProfilesDat, "55.5000") {
		t.Fatalf("в Profiles.dat нет исправленной широты")
	}
}

// TestCoordinateOverridesValidation — диапазон координат проверяется до постановки.
func TestCoordinateOverridesValidation(t *testing.T) {
	bad := Params{CoordinateOverrides: map[string]impedance.CoordOverride{"A": {Latitude: ptr(91)}}}
	if err := bad.Validate(); err == nil || !errors.Is(err, ErrPermanent) {
		t.Fatalf("ожидалась ErrPermanent: %v", err)
	}
	bad = Params{CoordinateOverrides: map[string]impedance.CoordOverride{"A": {Longitude: ptr(-181)}}}
	if err := bad.Validate(); err == nil || !errors.Is(err, ErrPermanent) {
		t.Fatalf("ожидалась ErrPermanent для долготы: %v", err)
	}
}

// TestHandleCallback — callback вызывается с финальным статусом.
func TestHandleCallback(t *testing.T) {
	d7 := realD7(t)
	p, _ := newTestProcessor(t)
	var got []string
	p.Callb = func(ctx context.Context, url, taskID, status string) error {
		got = append(got, url+":"+taskID+":"+status)
		return nil
	}
	if _, err := p.Handle(context.Background(), Message{TaskID: "cb-1", InputPath: d7, CallbackURL: "http://example/cb"}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != "http://example/cb:cb-1:done" {
		t.Fatalf("callback: %v", got)
	}
}

// TestProcessorRetryDelayIndexing — задержки по номеру попытки (индексация с нуля, обрезка по последней).
func TestProcessorRetryDelayIndexing(t *testing.T) {
	p, _ := newTestProcessor(t)
	p.Retry = []time.Duration{time.Second, 2 * time.Second}
	if got := p.retryDelay(0); got != time.Second {
		t.Errorf("retryDelay(0) = %v", got)
	}
	if got := p.retryDelay(1); got != 2*time.Second {
		t.Errorf("retryDelay(1) = %v", got)
	}
	if got := p.retryDelay(5); got != 2*time.Second {
		t.Errorf("retryDelay(5) = %v", got)
	}
	if got := p.retryDelay(-1); got != time.Second {
		t.Errorf("retryDelay(-1) = %v", got)
	}
}

// TestHTTPCallback — HTTP POST на callback_url с секретом и телом {task_id, status}.
func TestHTTPCallback(t *testing.T) {
	var gotBody string
	var gotSecret string
	var gotMethod string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotSecret = r.Header.Get("X-Callback-Secret")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	cb := HTTPCallback("секр")
	if err := cb(context.Background(), srv.URL, "t-cb", "done"); err != nil {
		t.Fatalf("HTTPCallback: %v", err)
	}
	if gotMethod != http.MethodPost || gotSecret != "секр" {
		t.Fatalf("method=%s secret=%q", gotMethod, gotSecret)
	}
	if !strings.Contains(gotBody, `"task_id":"t-cb"`) || !strings.Contains(gotBody, `"status":"done"`) {
		t.Fatalf("тело callback: %s", gotBody)
	}
	// не-2xx → ошибка
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer bad.Close()
	if err := HTTPCallback("")(context.Background(), bad.URL, "t", "done"); err == nil {
		t.Fatal("ожидалась ошибка при HTTP 500")
	}
}

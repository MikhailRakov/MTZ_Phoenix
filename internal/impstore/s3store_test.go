package impstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"mtz_phoenix/internal/s3client"
)

// fakeS3 — минимальный in-memory S3-совместимый сервер (path-style):
// GET/PUT /{bucket}/{key} с ETag и условиями If-Match / If-None-Match.
type fakeS3 struct {
	mu      sync.Mutex
	objects map[string][]byte
	etags   map[string]string
	seq     int
	srv     *httptest.Server
}

func newFakeS3(t *testing.T) *fakeS3 {
	t.Helper()
	f := &fakeS3{objects: map[string][]byte{}, etags: map[string]string{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeS3) cfg() s3client.Config {
	return s3client.Config{Endpoint: f.srv.URL, Region: "ru-1", Bucket: "testbucket", AccessKey: "k", SecretKey: "s", UsePathStyle: true}
}

func s3XML(w http.ResponseWriter, code int, errCode, msg string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(code)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`, errCode, msg)
}

func (f *fakeS3) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := strings.TrimPrefix(r.URL.Path, "/")
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		data, ok := f.objects[key]
		if !ok {
			s3XML(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
			return
		}
		w.Header().Set("ETag", f.etags[key])
		w.Header().Set("Content-Length", fmt.Sprint(len(data)))
		if r.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	case http.MethodPut:
		if inm := r.Header.Get("If-None-Match"); inm == "*" {
			if _, ok := f.objects[key]; ok {
				s3XML(w, http.StatusPreconditionFailed, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold")
				return
			}
		}
		if im := r.Header.Get("If-Match"); im != "" {
			if cur, ok := f.etags[key]; !ok || strings.Trim(cur, `"`) != strings.Trim(im, `"`) {
				s3XML(w, http.StatusPreconditionFailed, "PreconditionFailed", "ETag mismatch")
				return
			}
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			s3XML(w, http.StatusInternalServerError, "InternalError", err.Error())
			return
		}
		f.seq++
		etag := fmt.Sprintf(`"%d"`, f.seq)
		f.objects[key] = body
		f.etags[key] = etag
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)
	default:
		s3XML(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "not allowed")
	}
}

func (f *fakeS3) objectCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.objects)
}

func testS3Store(t *testing.T) (*S3Store, *fakeS3) {
	t.Helper()
	f := newFakeS3(t)
	s, err := NewS3Store(context.Background(), f.cfg(), "impedance")
	if err != nil {
		t.Fatal(err)
	}
	return s, f
}

func TestS3StoreCreateGetUpdate(t *testing.T) {
	s, f := testS3Store(t)
	ctx := context.Background()
	task := &Task{TaskID: "s3-task-1", InputPath: "s3://testbucket/raw/a.zip"}
	if err := s.Create(ctx, task); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if task.Status != StatusPending || task.CreatedAt.IsZero() {
		t.Errorf("Create не проставил поля: %+v", task)
	}
	// Повторное создание → ErrConflict (If-None-Match: * → 412).
	if err := s.Create(ctx, &Task{TaskID: "s3-task-1"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("повторный Create: %v, ожидался ErrConflict", err)
	}
	// Ключ объекта — <prefix>/tasks/<id>.json.
	if _, ok := f.objects["testbucket/impedance/tasks/s3-task-1.json"]; !ok {
		t.Fatalf("нет объекта задачи: %v", f.objects)
	}

	got, err := s.Get(ctx, "s3-task-1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.TaskID != "s3-task-1" || got.InputPath != "s3://testbucket/raw/a.zip" {
		t.Errorf("Get: %+v", got)
	}
	got.Status = StatusDone // копия не должна влиять на хранилище
	if cur, _ := s.Get(ctx, "s3-task-1"); cur.Status != StatusPending {
		t.Errorf("Get вернул невиваемую копию: %q", cur.Status)
	}

	var seenAttempts int
	mutated, err := s.Update(ctx, "s3-task-1", func(tk *Task) error {
		tk.Status = StatusProcessing
		tk.Attempts++
		tk.Error = "tmp"
		seenAttempts = tk.Attempts
		return nil
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if mutated.Status != StatusProcessing || mutated.Attempts != 1 || mutated.Error != "tmp" || seenAttempts != 1 {
		t.Errorf("Update: %+v", mutated)
	}
	if cur, _ := s.Get(ctx, "s3-task-1"); cur.Status != StatusProcessing || !cur.UpdatedAt.After(got.UpdatedAt) && cur.UpdatedAt.Equal(got.UpdatedAt) {
		t.Errorf("хранилище не сохранило статус: %+v", cur)
	}
}

func TestS3StoreUpdateConflict(t *testing.T) {
	s, f := testS3Store(t)
	ctx := context.Background()
	if err := s.Create(ctx, &Task{TaskID: "s3-conflict"}); err != nil {
		t.Fatal(err)
	}
	// Конкурентная запись меняет объект между Get и Put → Update должен
	// перечитать и применить mutate к свежей версии (повтор по If-Match).
	_, err := s.Update(ctx, "s3-conflict", func(tk *Task) error {
		// Кто-то другой записал задачу, пока мы держим её в памяти.
		if tk.Attempts == 0 {
			f.mu.Lock()
			f.seq++
			f.objects["testbucket/impedance/tasks/s3-conflict.json"] = []byte(`{"task_id":"s3-conflict","status":"pending","attempts":7,"created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}`)
			f.etags["testbucket/impedance/tasks/s3-conflict.json"] = fmt.Sprintf(`"%d"`, f.seq)
			f.mu.Unlock()
		}
		tk.Attempts++
		tk.Status = StatusDone
		return nil
	})
	if err != nil {
		t.Fatalf("Update с конфликтом: %v", err)
	}
	cur, err := s.Get(ctx, "s3-conflict")
	if err != nil {
		t.Fatal(err)
	}
	if cur.Attempts != 8 || cur.Status != StatusDone {
		t.Errorf("после повтора ожидалось attempts=8 status=done: %+v", cur)
	}
}

func TestS3StoreUpdateMutateError(t *testing.T) {
	s, _ := testS3Store(t)
	ctx := context.Background()
	if err := s.Create(ctx, &Task{TaskID: "s3-mutate-err"}); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("buм")
	if _, err := s.Update(ctx, "s3-mutate-err", func(tk *Task) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("ожидалась ошибка mutate: %v", err)
	}
	if _, err := s.Update(ctx, "s3-mutate-err", func(tk *Task) error { return ErrConflict }); !errors.Is(err, ErrConflict) {
		t.Fatalf("ErrConflict mutate: %v", err)
	}
}

func TestS3StoreNotFoundAndInvalidID(t *testing.T) {
	s, _ := testS3Store(t)
	ctx := context.Background()
	if _, err := s.Get(ctx, "нет-такой"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get несуществующей: %v", err)
	}
	if _, err := s.LoadResult(ctx, "нет-такой"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("LoadResult несуществующего: %v", err)
	}
	for _, bad := range []string{"", "../x", "a/b", "a..b"} {
		if _, err := s.Get(ctx, bad); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get(%q): %v", bad, err)
		}
		if err := s.Create(ctx, &Task{TaskID: bad}); err == nil {
			t.Errorf("Create(%q): ожидалась ошибка", bad)
		}
		if _, err := s.Update(ctx, bad, func(*Task) error { return nil }); !errors.Is(err, ErrNotFound) {
			t.Errorf("Update(%q): %v", bad, err)
		}
		if _, err := s.LoadResult(ctx, bad); !errors.Is(err, ErrNotFound) {
			t.Errorf("LoadResult(%q): %v", bad, err)
		}
		if _, err := s.SaveResult(ctx, bad, []byte("x")); err == nil {
			t.Errorf("SaveResult(%q): ожидалась ошибка", bad)
		}
	}
}

func TestS3StoreResultAndUpload(t *testing.T) {
	s, f := testS3Store(t)
	ctx := context.Background()
	if err := s.Create(ctx, &Task{TaskID: "s3-res"}); err != nil {
		t.Fatal(err)
	}
	key, err := s.SaveResult(ctx, "s3-res", []byte(`{"ok":true}`))
	if err != nil {
		t.Fatalf("SaveResult: %v", err)
	}
	if key != "s3://testbucket/impedance/results/s3-res.json" {
		t.Errorf("ключ результата: %q", key)
	}
	data, err := s.LoadResult(ctx, "s3-res")
	if err != nil || string(data) != `{"ok":true}` {
		t.Errorf("LoadResult: %v %q", err, data)
	}

	path, err := s.SaveUpload(ctx, "s3-res", "../evil/archive.zip", strings.NewReader("данные архива"))
	if err != nil {
		t.Fatalf("SaveUpload: %v", err)
	}
	if path != "s3://testbucket/impedance/uploads/s3-res/archive.zip" {
		t.Errorf("input_path загрузки: %q", path)
	}
	if blob := f.objects["testbucket/impedance/uploads/s3-res/archive.zip"]; string(blob) != "данные архива" {
		t.Errorf("объект загрузки: %q", blob)
	}
	if _, err := s.SaveUpload(ctx, "s3-res", "empty.zip", strings.NewReader("")); err == nil {
		t.Errorf("пустая загрузка должна быть ошибкой")
	}
}

func TestS3StorePrefixDefault(t *testing.T) {
	f := newFakeS3(t)
	cfg := f.cfg()
	cfg.Bucket = ""
	if _, err := NewS3Store(context.Background(), cfg, ""); err == nil {
		t.Fatal("без бакета ожидалась ошибка")
	}
	cfg = f.cfg()
	cfg.Endpoint = ""
	if _, err := NewS3Store(context.Background(), cfg, ""); err == nil {
		t.Fatal("без endpoint ожидалась ошибка")
	}
	s, err := NewS3Store(context.Background(), f.cfg(), "/")
	if err != nil {
		t.Fatal(err)
	}
	if s.prefix != "impedance" || s.bucket != "testbucket" {
		t.Errorf("по умолчанию prefix=%q bucket=%q", s.prefix, s.bucket)
	}
}

func TestNewStoreFactory(t *testing.T) {
	dir := t.TempDir()
	st, err := NewStore(context.Background(), "", dir, "", s3client.Config{})
	if err != nil {
		t.Fatalf("file: %v", err)
	}
	if _, ok := st.(*FileStore); !ok {
		t.Errorf("ожидался FileStore, получен %T", st)
	}
	if _, err := NewStore(context.Background(), "postgres", dir, "", s3client.Config{}); err == nil {
		t.Error("неизвестный backend должен быть ошибкой")
	}
	if _, err := NewStore(context.Background(), "s3", dir, "", s3client.Config{}); err == nil {
		t.Error("s3 без настроек должен быть ошибкой")
	}
	f := newFakeS3(t)
	st, err = NewStore(context.Background(), "s3", dir, "imp", f.cfg())
	if err != nil {
		t.Fatalf("s3: %v", err)
	}
	if _, ok := st.(*S3Store); !ok {
		t.Errorf("ожидался S3Store, получен %T", st)
	}
}

func TestFileStoreSaveUpload(t *testing.T) {
	dir := t.TempDir()
	s, err := NewFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	path, err := s.SaveUpload(context.Background(), "t1", "../x/archive.zip", strings.NewReader("abc"))
	if err != nil {
		t.Fatal(err)
	}
	if path != dir+"/uploads/t1/archive.zip" {
		t.Errorf("путь: %q", path)
	}
	if _, err := s.SaveUpload(context.Background(), "../bad", "a", strings.NewReader("x")); err == nil {
		t.Error("плохой task_id должен быть ошибкой")
	}
}

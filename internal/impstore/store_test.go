package impstore

import (
	"context"
	"strings"
	"sync"
	"testing"
)

func TestFileStoreCreateGetUpdate(t *testing.T) {
	dir := t.TempDir()
	s, err := NewFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	task := &Task{TaskID: "task-1", InputPath: "/tmp/x.zip"}
	if err := s.Create(ctx, task); err != nil {
		t.Fatal(err)
	}
	if err := s.Create(ctx, task); err != ErrConflict {
		t.Fatalf("повторное создание: %v, ожидался ErrConflict", err)
	}
	got, err := s.Get(ctx, "task-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusPending {
		t.Fatalf("статус: %q", got.Status)
	}
	// Clone: изменение копии не меняет хранилище.
	got.Status = StatusDone
	mutated, err := s.Update(ctx, "task-1", func(tk *Task) error {
		tk.Status = StatusProcessing
		tk.Attempts++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if mutated.Status != StatusProcessing || mutated.Attempts != 1 {
		t.Fatalf("после Update: %+v", mutated)
	}
	cur, _ := s.Get(ctx, "task-1")
	if cur.Status != StatusProcessing {
		t.Fatalf("хранилище не сохранило статус: %q", cur.Status)
	}
}

func TestFileStoreNotFoundAndValidID(t *testing.T) {
	dir := t.TempDir()
	s, err := NewFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := s.Get(ctx, "нет-такой"); err != ErrNotFound {
		t.Fatalf("ожидался ErrNotFound, получено %v", err)
	}
	for _, bad := range []string{"", "../x", "a/b", "a..b", ".hidden", "a b", strings.Repeat("x", 200)} {
		if ValidID(bad) {
			t.Errorf("ValidID(%q) = true, ожидалось false", bad)
		}
	}
	for _, ok := range []string{"abc", "task_1.acme-2", "A1"} {
		if !ValidID(ok) {
			t.Errorf("ValidID(%q) = false, ожидалось true", ok)
		}
	}
	if _, err := s.Get(ctx, "../escape"); err != ErrNotFound {
		t.Errorf("траверсал-путь должен давать ErrNotFound: %v", err)
	}
}

func TestFileStoreSaveLoadResult(t *testing.T) {
	dir := t.TempDir()
	s, _ := NewFileStore(dir)
	ctx := context.Background()
	key, err := s.SaveResult(ctx, "task-r", []byte(`{"ok":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if key != "results/task-r.json" {
		t.Fatalf("ключ результата: %q", key)
	}
	data, err := s.LoadResult(ctx, "task-r")
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != `{"ok":true}` {
		t.Fatalf("результат: %s", data)
	}
	if _, err := s.LoadResult(ctx, "missing"); err != ErrNotFound {
		t.Fatalf("ожидался ErrNotFound: %v", err)
	}
}

func TestFileStoreConcurrentUpdate(t *testing.T) {
	dir := t.TempDir()
	s, _ := NewFileStore(dir)
	ctx := context.Background()
	if err := s.Create(ctx, &Task{TaskID: "c1"}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	const n = 20
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			_, err := s.Update(ctx, "c1", func(tk *Task) error {
				tk.Attempts++
				return nil
			})
			if err != nil {
				t.Errorf("Update: %v", err)
			}
		}()
	}
	wg.Wait()
	cur, _ := s.Get(ctx, "c1")
	if cur.Attempts != n {
		t.Fatalf("потеря обновлений: attempts=%d, ожидалось %d", cur.Attempts, n)
	}
}

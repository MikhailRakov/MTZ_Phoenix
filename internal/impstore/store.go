// Package impstore — хранилище задач и результатов очереди impedance_queue.
//
// Реализация по умолчанию — файловое хранилище (FileStore): каждая задача —
// JSON-файл tasks/<task_id>.json, результат — results/<task_id>.json.
// Интерфейс Store позволяет позже заменить его на PostgreSQL/S3-адаптер
// без изменения консьюмера и API.
package impstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Статусы задачи.
const (
	StatusPending    = "pending"
	StatusProcessing = "processing"
	StatusDone       = "done"
	StatusFailed     = "failed"
)

// ErrNotFound — задача/результат не найдены.
var ErrNotFound = errors.New("impstore: not found")

// ErrConflict — состояние задачи изменилось конкурентно (CAS-конфликт).
var ErrConflict = errors.New("impstore: conflict")

// Task — состояние задачи импеданса.
type Task struct {
	TaskID        string         `json:"task_id"`
	Status        string         `json:"status"`
	InputName     string         `json:"input_name,omitempty"`
	InputPath     string         `json:"input_path,omitempty"` // локальный путь к сырым данным (file:// или путь)
	Params        map[string]any `json:"params,omitempty"`     // sampling_rate, notch_freq, segment_length, robust_method, ...
	CallbackURL   string         `json:"callback_url,omitempty"`
	Error         string         `json:"error,omitempty"`
	PermanentErr  bool           `json:"permanent_error,omitempty"`
	Attempts      int            `json:"attempts"`
	ResultKey     string         `json:"result_key,omitempty"`
	ResultSummary *Summary       `json:"result_summary,omitempty"`
	CreatedAt     time.Time      `json:"created_at"`
	UpdatedAt     time.Time      `json:"updated_at"`
	CompletedAt   *time.Time     `json:"completed_at,omitempty"`
}

// SkippedInfo — станция, пропущенная при обработке.
type SkippedInfo struct {
	ID     string `json:"id"`
	Reason string `json:"reason"`
}

// Summary — краткая сводка результата (для статуса).
type Summary struct {
	Stations int           `json:"stations"`
	Periods  int           `json:"periods"`
	Rows     int           `json:"rows"`
	Bytes    int           `json:"bytes"`
	Used     []string      `json:"used_stations,omitempty"`
	Skipped  []SkippedInfo `json:"skipped_stations,omitempty"`
	Warnings int           `json:"warnings"`
}

// Clone делает глубокую копию задачи (для безопасной выдачи наружу).
func (t *Task) Clone() *Task {
	if t == nil {
		return nil
	}
	cp := *t
	if t.Params != nil {
		cp.Params = make(map[string]any, len(t.Params))
		for k, v := range t.Params {
			cp.Params[k] = v
		}
	}
	if t.ResultSummary != nil {
		s := *t.ResultSummary
		s.Used = append([]string(nil), t.ResultSummary.Used...)
		s.Skipped = append([]SkippedInfo(nil), t.ResultSummary.Skipped...)
		cp.ResultSummary = &s
	}
	if t.CompletedAt != nil {
		c := *t.CompletedAt
		cp.CompletedAt = &c
	}
	return &cp
}

// Store — интерфейс хранилища задач.
type Store interface {
	Create(ctx context.Context, task *Task) error
	Get(ctx context.Context, taskID string) (*Task, error)
	// Update применяет mutate к текущей версии задачи под блокировкой и
	// сохраняет результат; mutate может вернуть ErrConflict, чтобы откатить изменения.
	Update(ctx context.Context, taskID string, mutate func(t *Task) error) (*Task, error)
	SaveResult(ctx context.Context, taskID string, data []byte) (string, error)
	LoadResult(ctx context.Context, taskID string) ([]byte, error)
	// SaveUpload сохраняет сырые входные данные (загрузка через API) и
	// возвращает input_path для сообщения очереди (локальный путь или s3://).
	SaveUpload(ctx context.Context, taskID, name string, r io.Reader) (string, error)
}

// SanitizeUploadName приводит имя загруженного файла к безопасному имени
// (без каталогов, путей и управляющих символов).
func SanitizeUploadName(name string) string {
	name = strings.ReplaceAll(name, "\\", "/")
	name = filepath.Base(name)
	name = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, name)
	name = strings.TrimSpace(name)
	if name == "" || name == "." || name == "/" || name == ".." {
		return "archive.bin"
	}
	return name
}

var idRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

// ValidID проверяет, что идентификатор безопасен как имя файла.
func ValidID(id string) bool { return idRE.MatchString(id) && !containsTraversal(id) }

func containsTraversal(s string) bool {
	for i := 0; i+1 < len(s); i++ {
		if s[i] == '.' && s[i+1] == '.' {
			return true
		}
	}
	return false
}

// FileStore — файловое хранилище задач/результатов/входных данных.
type FileStore struct {
	dir string

	mu      sync.Mutex
	taskMu  map[string]*sync.Mutex
	writeMu sync.Mutex
}

// NewFileStore создаёт хранилище в каталоге dir (создаётся при необходимости).
func NewFileStore(dir string) (*FileStore, error) {
	if dir == "" {
		return nil, fmt.Errorf("impstore: пустой каталог хранилища")
	}
	for _, sub := range []string{"", "tasks", "results", "uploads"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			return nil, fmt.Errorf("impstore: создать каталог: %w", err)
		}
	}
	return &FileStore{dir: dir, taskMu: map[string]*sync.Mutex{}}, nil
}

// Dir возвращает корневой каталог хранилища.
func (s *FileStore) Dir() string { return s.dir }

// UploadsDir — каталог сырых входных данных.
func (s *FileStore) UploadsDir() string { return filepath.Join(s.dir, "uploads") }

func (s *FileStore) taskPath(id string) string   { return filepath.Join(s.dir, "tasks", id+".json") }
func (s *FileStore) resultPath(id string) string { return filepath.Join(s.dir, "results", id+".json") }

func (s *FileStore) lockFor(id string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.taskMu[id]
	if !ok {
		m = &sync.Mutex{}
		s.taskMu[id] = m
	}
	return m
}

func writeFileAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return err
	}
	return nil
}

// Create сохраняет новую задачу. Ошибка ErrConflict, если задача уже существует.
func (s *FileStore) Create(ctx context.Context, task *Task) error {
	if task == nil || !ValidID(task.TaskID) {
		return fmt.Errorf("impstore: некорректный task_id %q", taskIDOf(task))
	}
	m := s.lockFor(task.TaskID)
	m.Lock()
	defer m.Unlock()
	if _, err := os.Stat(s.taskPath(task.TaskID)); err == nil {
		return ErrConflict
	}
	now := time.Now().UTC()
	if task.CreatedAt.IsZero() {
		task.CreatedAt = now
	}
	task.UpdatedAt = now
	if task.Status == "" {
		task.Status = StatusPending
	}
	data, err := json.MarshalIndent(task, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(s.taskPath(task.TaskID), data)
}

func taskIDOf(t *Task) string {
	if t == nil {
		return ""
	}
	return t.TaskID
}

func (s *FileStore) readTask(id string) (*Task, error) {
	data, err := os.ReadFile(s.taskPath(id))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	var t Task
	if err := json.Unmarshal(data, &t); err != nil {
		return nil, fmt.Errorf("impstore: повреждён файл задачи %s: %w", id, err)
	}
	return &t, nil
}

// Get возвращает копию задачи.
func (s *FileStore) Get(ctx context.Context, taskID string) (*Task, error) {
	if !ValidID(taskID) {
		return nil, ErrNotFound
	}
	m := s.lockFor(taskID)
	m.Lock()
	defer m.Unlock()
	t, err := s.readTask(taskID)
	if err != nil {
		return nil, err
	}
	return t.Clone(), nil
}

// Update — read-modify-write под блокировкой задачи с атомарной записью.
func (s *FileStore) Update(ctx context.Context, taskID string, mutate func(t *Task) error) (*Task, error) {
	if !ValidID(taskID) {
		return nil, ErrNotFound
	}
	m := s.lockFor(taskID)
	m.Lock()
	defer m.Unlock()
	t, err := s.readTask(taskID)
	if err != nil {
		return nil, err
	}
	if err := mutate(t); err != nil {
		return nil, err
	}
	t.UpdatedAt = time.Now().UTC()
	data, err := json.MarshalIndent(t, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := writeFileAtomic(s.taskPath(taskID), data); err != nil {
		return nil, err
	}
	return t.Clone(), nil
}

// SaveResult атомарно сохраняет JSON результата и возвращает ключ (путь относительно хранилища).
func (s *FileStore) SaveResult(ctx context.Context, taskID string, data []byte) (string, error) {
	if !ValidID(taskID) {
		return "", fmt.Errorf("impstore: некорректный task_id %q", taskID)
	}
	if err := writeFileAtomic(s.resultPath(taskID), data); err != nil {
		return "", err
	}
	return "results/" + taskID + ".json", nil
}

// SaveUpload сохраняет загруженный файл в uploads/<task_id>/<name> и
// возвращает абсолютный путь к нему (input_path для консьюмера).
func (s *FileStore) SaveUpload(ctx context.Context, taskID, name string, r io.Reader) (string, error) {
	if !ValidID(taskID) {
		return "", fmt.Errorf("impstore: некорректный task_id %q", taskID)
	}
	dir := filepath.Join(s.UploadsDir(), taskID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	safeName := SanitizeUploadName(name)
	path := filepath.Join(dir, safeName)
	tmp, err := os.CreateTemp(dir, ".upload-*")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	if _, err := io.Copy(tmp, r); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return "", err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return "", err
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return "", err
	}
	if abs, err := filepath.Abs(path); err == nil {
		path = abs
	}
	return path, nil
}

// LoadResult читает результат задачи.
func (s *FileStore) LoadResult(ctx context.Context, taskID string) ([]byte, error) {
	if !ValidID(taskID) {
		return nil, ErrNotFound
	}
	data, err := os.ReadFile(s.resultPath(taskID))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return data, nil
}

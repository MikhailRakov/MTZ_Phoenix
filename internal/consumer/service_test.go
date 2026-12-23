package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"mtz_phoenix/internal/impjob"

	"github.com/sirupsen/logrus"
)

const testBucket = "phoenix-test"

type storedObject struct {
	data         []byte
	contentType  string
	cacheControl string
}

type memoryStore struct {
	mu       sync.Mutex
	objects  map[string]storedObject
	getErr   map[string]error
	putErr   map[string]error
	putCalls int
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		objects: map[string]storedObject{},
		getErr:  map[string]error{},
		putErr:  map[string]error{},
	}
}

func (s *memoryStore) GetObject(_ context.Context, key string) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.getErr[key]; err != nil {
		return nil, false, err
	}
	obj, ok := s.objects[key]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), obj.data...), true, nil
}

func (s *memoryStore) PutObject(_ context.Context, key string, data []byte, contentType, cacheControl string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.putCalls++
	if err := s.putErr[key]; err != nil {
		return err
	}
	s.objects[key] = storedObject{
		data:         append([]byte(nil), data...),
		contentType:  contentType,
		cacheControl: cacheControl,
	}
	return nil
}

func (s *memoryStore) ObjectExists(_ context.Context, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.getErr[key]; err != nil {
		return false, err
	}
	_, ok := s.objects[key]
	return ok, nil
}

func (s *memoryStore) object(key string) (storedObject, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objects[key]
	return obj, ok
}

type fakeProcessor struct {
	calls  int
	input  string
	params impjob.Params
	result *impjob.Result
	err    error
}

func (p *fakeProcessor) Convert(_ context.Context, inputPath string, params impjob.Params) (*impjob.Result, error) {
	p.calls++
	p.input = inputPath
	p.params = params
	if p.err != nil {
		return nil, p.err
	}
	if p.result != nil {
		return p.result, nil
	}
	return &impjob.Result{
		ProfilesDat: "Profiles.dat result\n",
		Used:        []string{"ST01"},
		Header: impjob.ProfilesHeader{
			PeriodsCount: 33,
			Rows:         132,
			Bytes:        20,
		},
	}, nil
}

func testLogger() *logrus.Logger {
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	return logger
}

func validMessage() Message {
	return Message{
		UserID:      "user-1",
		SolutionID:  "solution-1",
		S3FileKey:   "users/user-1/solutions/solution-1/raw/station.zip",
		MetadataKey: "users/user-1/solutions/solution-1/raw/station_metadata.json",
		TaskID:      "task-1",
		Timestamp:   1760000000,
	}
}

func readStoredStatus(t *testing.T, store *memoryStore, msg Message) StatusPayload {
	t.Helper()
	obj, ok := store.object(msg.StatusKey())
	if !ok {
		t.Fatalf("status.json %q не записан", msg.StatusKey())
	}
	status, err := readStatus(obj.data)
	if err != nil {
		t.Fatalf("разбор status.json: %v", err)
	}
	return status
}

func TestServiceHandleSuccess(t *testing.T) {
	store := newMemoryStore()
	msg := validMessage()
	store.objects[msg.MetadataObjectKey()] = storedObject{
		data: []byte(`{"stationId":"ST01","latitude":55.2,"longitude":37.4}`),
	}
	proc := &fakeProcessor{}
	svc := NewService(store, proc, testBucket, testLogger())

	out, err := svc.Handle(context.Background(), msg, false)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if !out.Ack || out.Requeue || out.Status != statusCompleted || out.ResultKey != msg.ResultKey() {
		t.Fatalf("неожиданный Outcome: %+v", out)
	}
	if proc.calls != 1 {
		t.Fatalf("Convert вызван %d раз, ожидалось 1", proc.calls)
	}
	if want := "s3://phoenix-test/" + msg.S3FileKey; proc.input != want {
		t.Fatalf("вход Convert = %q, ожидался %q", proc.input, want)
	}
	override := proc.params.CoordinateOverrides["ST01"]
	if override.Latitude == nil || *override.Latitude != 55.2 || override.Longitude == nil || *override.Longitude != 37.4 {
		t.Fatalf("координаты из metadata не дошли до Processor: %+v", override)
	}

	result, ok := store.object(msg.ResultKey())
	if !ok {
		t.Fatalf("Profiles.dat не загружен в %s", msg.ResultKey())
	}
	if string(result.data) != "Profiles.dat result\n" {
		t.Fatalf("неожиданное содержимое Profiles.dat: %q", result.data)
	}
	if result.contentType != "text/plain; charset=utf-8" {
		t.Fatalf("Content-Type результата = %q", result.contentType)
	}

	status := readStoredStatus(t, store, msg)
	if status.Status != statusCompleted || status.Stage != stageCompleted || status.TaskID != msg.TaskID {
		t.Fatalf("неожиданный completed status: %+v", status)
	}
	if status.ResultKey != msg.ResultKey() || status.StageTotal != stageTotal {
		t.Fatalf("result_key/stage_total неверны: %+v", status)
	}
	if status.StartedAt == "" || status.UpdatedAt == "" {
		t.Fatalf("нет timestamps в status.json: %+v", status)
	}
}

func TestServiceHandleDuplicate(t *testing.T) {
	store := newMemoryStore()
	msg := validMessage()
	statusBody, _ := json.Marshal(StatusPayload{
		UserID: msg.UserID, SolutionID: msg.SolutionID, TaskID: msg.TaskID,
		Status: statusCompleted, ResultKey: msg.ResultKey(),
	})
	store.objects[msg.StatusKey()] = storedObject{data: statusBody}
	store.objects[msg.ResultKey()] = storedObject{data: []byte("ready")}
	proc := &fakeProcessor{}
	svc := NewService(store, proc, testBucket, testLogger())

	out, err := svc.Handle(context.Background(), msg, false)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if !out.Ack || !out.Skipped || out.Status != statusCompleted {
		t.Fatalf("завершённая задача должна быть пропущена: %+v", out)
	}
	if proc.calls != 0 {
		t.Fatalf("для дубликата Convert не должен вызываться, вызван %d раз", proc.calls)
	}
}

func TestServiceHandleDuplicateNeedsResultAndTaskID(t *testing.T) {
	tests := []struct {
		name      string
		statusID  string
		hasResult bool
	}{
		{name: "результат отсутствует", statusID: "task-1", hasResult: false},
		{name: "другой task_id", statusID: "task-old", hasResult: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newMemoryStore()
			msg := validMessage()
			statusBody, _ := json.Marshal(StatusPayload{
				TaskID: tt.statusID, Status: statusCompleted, ResultKey: msg.ResultKey(),
			})
			store.objects[msg.StatusKey()] = storedObject{data: statusBody}
			if tt.hasResult {
				store.objects[msg.ResultKey()] = storedObject{data: []byte("old")}
			}
			proc := &fakeProcessor{}
			svc := NewService(store, proc, testBucket, testLogger())

			out, err := svc.Handle(context.Background(), msg, false)
			if err != nil {
				t.Fatalf("Handle: %v", err)
			}
			if proc.calls != 1 || out.Skipped {
				t.Fatalf("задача должна быть пересчитана: out=%+v calls=%d", out, proc.calls)
			}
		})
	}
}

func TestServiceHandleMissingMetadataIsNotFatal(t *testing.T) {
	store := newMemoryStore()
	msg := validMessage()
	proc := &fakeProcessor{}
	svc := NewService(store, proc, testBucket, testLogger())

	out, err := svc.Handle(context.Background(), msg, false)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if !out.Ack || out.Status != statusCompleted || proc.calls != 1 {
		t.Fatalf("без metadata задача должна завершиться: out=%+v calls=%d", out, proc.calls)
	}
}

func TestServiceHandleMalformedMetadata(t *testing.T) {
	store := newMemoryStore()
	msg := validMessage()
	store.objects[msg.MetadataObjectKey()] = storedObject{data: []byte(`{"stationId":`)}
	proc := &fakeProcessor{}
	svc := NewService(store, proc, testBucket, testLogger())

	out, err := svc.Handle(context.Background(), msg, false)
	if !errors.Is(err, impjob.ErrPermanent) {
		t.Fatalf("ожидалась permanent-ошибка, получено %v", err)
	}
	if !out.Ack || out.Requeue || proc.calls != 0 {
		t.Fatalf("битые metadata должны завершать задачу без Convert: out=%+v calls=%d", out, proc.calls)
	}
	if status := readStoredStatus(t, store, msg); status.Status != statusFailed || status.WillRetry {
		t.Fatalf("неожиданный failed status: %+v", status)
	}
}

func TestServiceHandleProcessorErrors(t *testing.T) {
	t.Run("permanent", func(t *testing.T) {
		store := newMemoryStore()
		msg := validMessage()
		msg.MetadataKey = ""
		proc := &fakeProcessor{err: fmt.Errorf("%w: bad archive", impjob.ErrPermanent)}
		svc := NewService(store, proc, testBucket, testLogger())

		out, err := svc.Handle(context.Background(), msg, false)
		if !errors.Is(err, impjob.ErrPermanent) || !out.Ack || out.Status != statusFailed {
			t.Fatalf("permanent error: out=%+v err=%v", out, err)
		}
		if status := readStoredStatus(t, store, msg); status.Status != statusFailed || status.WillRetry {
			t.Fatalf("неожиданный status: %+v", status)
		}
	})

	t.Run("transient first and redelivered", func(t *testing.T) {
		store := newMemoryStore()
		msg := validMessage()
		msg.MetadataKey = ""
		proc := &fakeProcessor{err: fmt.Errorf("%w: network", impjob.ErrTransient)}
		svc := NewService(store, proc, testBucket, testLogger())

		out, err := svc.Handle(context.Background(), msg, false)
		if !errors.Is(err, impjob.ErrTransient) || !out.Requeue || out.Ack || out.Status != statusQueued {
			t.Fatalf("первая transient-ошибка должна вернуть сообщение в очередь: out=%+v err=%v", out, err)
		}
		status := readStoredStatus(t, store, msg)
		if status.Status != statusQueued || !status.WillRetry || status.Error == "" {
			t.Fatalf("status после первой transient-ошибки: %+v", status)
		}

		out, err = svc.Handle(context.Background(), msg, true)
		if !errors.Is(err, impjob.ErrTransient) || !out.Ack || out.Requeue || out.Status != statusFailed {
			t.Fatalf("повторная transient-ошибка должна быть окончательной: out=%+v err=%v", out, err)
		}
		if status := readStoredStatus(t, store, msg); status.Status != statusFailed || status.WillRetry {
			t.Fatalf("status после повторной transient-ошибки: %+v", status)
		}
	})
}

func TestServiceHandleUploadErrorIsTransient(t *testing.T) {
	store := newMemoryStore()
	msg := validMessage()
	msg.MetadataKey = ""
	store.putErr[msg.ResultKey()] = errors.New("S3 недоступен")
	proc := &fakeProcessor{}
	svc := NewService(store, proc, testBucket, testLogger())

	out, err := svc.Handle(context.Background(), msg, false)
	if !errors.Is(err, impjob.ErrTransient) || !out.Requeue || out.Ack {
		t.Fatalf("ошибка загрузки результата должна быть transient: out=%+v err=%v", out, err)
	}
	if status := readStoredStatus(t, store, msg); status.Status != statusQueued || !status.WillRetry {
		t.Fatalf("status должен сообщать о повторе: %+v", status)
	}
}

func TestServiceHandleInvalidMessageStoresFailedStatus(t *testing.T) {
	store := newMemoryStore()
	msg := validMessage()
	msg.S3FileKey = "users/other/solutions/solution-1/raw/station.zip"
	proc := &fakeProcessor{}
	svc := NewService(store, proc, testBucket, testLogger())

	out, err := svc.Handle(context.Background(), msg, false)
	if !errors.Is(err, impjob.ErrPermanent) || !out.Ack || out.Status != statusFailed {
		t.Fatalf("некорректное сообщение должно подтверждаться как failed: out=%+v err=%v", out, err)
	}
	if proc.calls != 0 {
		t.Fatal("Convert не должен вызываться")
	}
	status := readStoredStatus(t, store, msg)
	if status.Status != statusFailed || !strings.Contains(status.Error, "не принадлежит решению") {
		t.Fatalf("неожиданный failed status: %+v", status)
	}
}

func TestServiceHandleRejectsForeignBucket(t *testing.T) {
	store := newMemoryStore()
	msg := validMessage()
	msg.MetadataKey = ""
	msg.S3FileKey = "s3://other-bucket/" + msg.S3FileKey
	proc := &fakeProcessor{}
	svc := NewService(store, proc, testBucket, testLogger())

	out, err := svc.Handle(context.Background(), msg, false)
	if !errors.Is(err, impjob.ErrPermanent) || !out.Ack || proc.calls != 0 {
		t.Fatalf("чужой bucket должен отклоняться: out=%+v err=%v", out, err)
	}
}

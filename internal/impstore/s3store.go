package impstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"mtz_phoenix/internal/s3client"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// S3Store — хранилище задач/результатов во внешнем объектном хранилище
// (S3/MinIO). Ключи: <prefix>/tasks/<task_id>.json, <prefix>/results/<task_id>.json,
// <prefix>/uploads/<task_id>/<file>. Согласованность обеспечивается условными
// запросами S3: Create — If-None-Match: *, Update — If-Match: <ETag> с повтором
// при конфликте. Замена FileStore для нескольких экземпляров API/консьюмера.
type S3Store struct {
	client *s3.Client
	bucket string
	prefix string

	mu     sync.Mutex
	taskMu map[string]*sync.Mutex
}

const (
	s3UploadPrefix = "uploads/"
	s3TaskPrefix   = "tasks/"
	s3ResultPrefix = "results/"
)

// NewS3Store создаёт хранилище в S3-бакете. prefix — корневой префикс ключей
// (например "impedance"); пустой → "impedance".
func NewS3Store(ctx context.Context, cfg s3client.Config, prefix string) (*S3Store, error) {
	if !cfg.Enabled() {
		return nil, fmt.Errorf("impstore: S3 не настроен (задайте AWS_S3_ENDPOINT, AWS_S3_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)")
	}
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("impstore: не задан бакет S3 (AWS_S3_BUCKET_NAME)")
	}
	client, err := s3client.New(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("impstore: S3-клиент: %w", err)
	}
	prefix = strings.Trim(prefix, "/")
	if prefix == "" {
		prefix = "impedance"
	}
	return &S3Store{client: client, bucket: cfg.Bucket, prefix: prefix, taskMu: map[string]*sync.Mutex{}}, nil
}

func (s *S3Store) key(rel string) string { return s.prefix + "/" + rel }

func (s *S3Store) taskKey(id string) string   { return s.key(s3TaskPrefix + id + ".json") }
func (s *S3Store) resultKey(id string) string { return s.key(s3ResultPrefix + id + ".json") }

func (s *S3Store) lockFor(id string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.taskMu[id]
	if !ok {
		m = &sync.Mutex{}
		s.taskMu[id] = m
	}
	return m
}

// s3ErrorCode возвращает код ошибки AWS SDK (или пустую строку).
func s3ErrorCode(err error) string {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae.ErrorCode()
	}
	return ""
}

func isS3NotFound(err error) bool {
	switch s3ErrorCode(err) {
	case "NoSuchKey", "NotFound", "NoSuchBucket":
		return true
	}
	return false
}

func isS3Precondition(err error) bool {
	return s3ErrorCode(err) == "PreconditionFailed"
}

func isS3NotImplemented(err error) bool {
	c := s3ErrorCode(err)
	return c == "NotImplemented" || c == "XNotImplemented"
}

func (s *S3Store) getRaw(ctx context.Context, key string) (data []byte, etag string, err error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket), Key: aws.String(key),
	})
	if err != nil {
		if isS3NotFound(err) {
			return nil, "", ErrNotFound
		}
		return nil, "", err
	}
	defer out.Body.Close()
	data, err = io.ReadAll(out.Body)
	if err != nil {
		return nil, "", err
	}
	if out.ETag != nil {
		etag = *out.ETag
	}
	return data, etag, nil
}

func (s *S3Store) putCond(ctx context.Context, key string, data []byte, ifMatch, ifNoneMatch *string) (string, error) {
	in := &s3.PutObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(data),
		ContentType: aws.String("application/json"),
		IfMatch:     ifMatch,
		IfNoneMatch: ifNoneMatch,
	}
	out, err := s.client.PutObject(ctx, in)
	if err != nil {
		return "", err
	}
	if out.ETag != nil {
		return *out.ETag, nil
	}
	return "", nil
}

// Create сохраняет новую задачу; при существующей задаче — ErrConflict.
func (s *S3Store) Create(ctx context.Context, task *Task) error {
	if task == nil || !ValidID(task.TaskID) {
		return fmt.Errorf("impstore: некорректный task_id %q", taskIDOf(task))
	}
	m := s.lockFor(task.TaskID)
	m.Lock()
	defer m.Unlock()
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
	_, err = s.putCond(ctx, s.taskKey(task.TaskID), data, nil, aws.String("*"))
	if err == nil {
		return nil
	}
	if isS3Precondition(err) {
		return ErrConflict
	}
	if isS3NotImplemented(err) {
		// Хранилище не поддерживает условную запись: проверяем вручную.
		if _, _, gerr := s.getRaw(ctx, s.taskKey(task.TaskID)); gerr == nil {
			return ErrConflict
		} else if !errors.Is(gerr, ErrNotFound) {
			return gerr
		}
		if _, perr := s.putCond(ctx, s.taskKey(task.TaskID), data, nil, nil); perr != nil {
			return perr
		}
		return nil
	}
	return err
}

// Get возвращает задачу.
func (s *S3Store) Get(ctx context.Context, taskID string) (*Task, error) {
	if !ValidID(taskID) {
		return nil, ErrNotFound
	}
	data, _, err := s.getRaw(ctx, s.taskKey(taskID))
	if err != nil {
		return nil, err
	}
	var t Task
	if err := json.Unmarshal(data, &t); err != nil {
		return nil, fmt.Errorf("impstore: повреждён объект задачи %s: %w", taskID, err)
	}
	return t.Clone(), nil
}

// Update — read-modify-write с условной записью (If-Match по ETag) и повтором
// при конфликте с другим писателем.
func (s *S3Store) Update(ctx context.Context, taskID string, mutate func(t *Task) error) (*Task, error) {
	if !ValidID(taskID) {
		return nil, ErrNotFound
	}
	m := s.lockFor(taskID)
	m.Lock()
	defer m.Unlock()
	const maxAttempts = 5
	for attempt := 0; attempt < maxAttempts; attempt++ {
		data, etag, err := s.getRaw(ctx, s.taskKey(taskID))
		if err != nil {
			return nil, err
		}
		var t Task
		if err := json.Unmarshal(data, &t); err != nil {
			return nil, fmt.Errorf("impstore: повреждён объект задачи %s: %w", taskID, err)
		}
		if err := mutate(&t); err != nil {
			return nil, err
		}
		t.UpdatedAt = time.Now().UTC()
		out, err := json.MarshalIndent(&t, "", "  ")
		if err != nil {
			return nil, err
		}
		var ifMatch *string
		if etag != "" {
			ifMatch = aws.String(etag)
		}
		_, err = s.putCond(ctx, s.taskKey(taskID), out, ifMatch, nil)
		if err == nil {
			return t.Clone(), nil
		}
		if isS3Precondition(err) || isS3NotImplemented(err) {
			if attempt < maxAttempts-1 {
				continue
			}
			return nil, ErrConflict
		}
		return nil, err
	}
	return nil, ErrConflict
}

// SaveResult сохраняет JSON результата; возвращает ключ s3://bucket/key.
func (s *S3Store) SaveResult(ctx context.Context, taskID string, data []byte) (string, error) {
	if !ValidID(taskID) {
		return "", fmt.Errorf("impstore: некорректный task_id %q", taskID)
	}
	key := s.resultKey(taskID)
	in := &s3.PutObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(data),
		ContentType: aws.String("application/json"),
	}
	if _, err := s.client.PutObject(ctx, in); err != nil {
		return "", err
	}
	return "s3://" + s.bucket + "/" + key, nil
}

// LoadResult читает результат задачи.
func (s *S3Store) LoadResult(ctx context.Context, taskID string) ([]byte, error) {
	if !ValidID(taskID) {
		return nil, ErrNotFound
	}
	data, _, err := s.getRaw(ctx, s.resultKey(taskID))
	if err != nil {
		return nil, err
	}
	return data, nil
}

// SaveUpload сохраняет сырые входные данные в S3 и возвращает input_path
// вида s3://bucket/<prefix>/uploads/<task_id>/<name>.
func (s *S3Store) SaveUpload(ctx context.Context, taskID, name string, r io.Reader) (string, error) {
	if !ValidID(taskID) {
		return "", fmt.Errorf("impstore: некорректный task_id %q", taskID)
	}
	name = SanitizeUploadName(name)
	key := s.key(s3UploadPrefix + taskID + "/" + name)
	// Тело читается в память целиком (размер ограничивает MaxUploadMB в API);
	// так PutObject сразу знает Content-Length и может посчитать контрольную сумму.
	data, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	if len(data) == 0 {
		return "", fmt.Errorf("impstore: пустой файл")
	}
	if _, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(data),
		ContentType:   aws.String("application/octet-stream"),
		ContentLength: aws.Int64(int64(len(data))),
	}); err != nil {
		return "", err
	}
	return "s3://" + s.bucket + "/" + key, nil
}

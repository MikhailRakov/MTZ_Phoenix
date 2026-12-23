// Package consumer реализует RabbitMQ-консьюмер очереди phoenix_conversion_tasks.
package consumer

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode"

	"mtz_phoenix/internal/impjob"
)

// QueuePhoenixConversion — очередь, которую декларирует MTZ_S и читает этот
// консьюмер.
const QueuePhoenixConversion = "phoenix_conversion_tasks"

// Message — сообщение phoenix_conversion_tasks. Обязательные поля совпадают с
// тем, что публикует MTZ_S. Params необязателен и позволяет переопределить
// параметры DSP из сообщения.
type Message struct {
	UserID      string        `json:"user_id"`
	SolutionID  string        `json:"solution_id"`
	S3FileKey   string        `json:"s3_file_key"`
	MetadataKey string        `json:"metadata_key,omitempty"`
	TaskID      string        `json:"task_id"`
	Timestamp   int64         `json:"timestamp,omitempty"`
	Params      impjob.Params `json:"params,omitempty"`
}

// DecodeMessage разбирает JSON сообщения. Семантическая валидация выполняется
// отдельно через Validate, чтобы вызывающий код мог сохранить понятную
// диагностику.
func DecodeMessage(data []byte) (Message, error) {
	var msg Message
	if err := json.Unmarshal(data, &msg); err != nil {
		return Message{}, fmt.Errorf("%w: некорректный JSON сообщения: %v", impjob.ErrPermanent, err)
	}
	return msg, nil
}

// Validate проверяет поля и не позволяет записывать статусы/результаты вне
// каталога указанного пользователя и решения.
func (m Message) Validate() error {
	if !validPathPart(m.UserID) {
		return fmt.Errorf("%w: некорректный user_id %q", impjob.ErrPermanent, m.UserID)
	}
	if !validPathPart(m.SolutionID) {
		return fmt.Errorf("%w: некорректный solution_id %q", impjob.ErrPermanent, m.SolutionID)
	}
	if !validTaskID(m.TaskID) {
		return fmt.Errorf("%w: некорректный task_id %q", impjob.ErrPermanent, m.TaskID)
	}

	prefix := m.solutionPrefix()
	rawInput := strings.TrimSpace(m.S3FileKey)
	inputKey := rawInput
	if strings.HasPrefix(rawInput, "s3://") {
		// Формат s3://bucket/key тоже поддерживаем, но для текущего MTZ_S
		// ожидается обычный S3-ключ.
		_, key, err := impjob.ParseS3Path(rawInput, "")
		if err != nil {
			return fmt.Errorf("%w: некорректный s3_file_key %q: %v", impjob.ErrPermanent, m.S3FileKey, err)
		}
		inputKey = key
	}
	if inputKey == "" || strings.HasPrefix(inputKey, "/") || hasParentSegment(inputKey) {
		return fmt.Errorf("%w: некорректный s3_file_key %q", impjob.ErrPermanent, m.S3FileKey)
	}
	if !strings.HasPrefix(inputKey, prefix) {
		return fmt.Errorf("%w: s3_file_key %q не принадлежит решению %s/%s", impjob.ErrPermanent, m.S3FileKey, m.UserID, m.SolutionID)
	}

	if m.MetadataKey != "" {
		key := m.MetadataObjectKey()
		if key == "" || hasParentSegment(key) || !strings.HasPrefix(key, prefix) {
			return fmt.Errorf("%w: некорректный metadata_key %q", impjob.ErrPermanent, m.MetadataKey)
		}
	}
	if err := m.Params.Validate(); err != nil {
		return err
	}
	return nil
}

// ValidateBucket не позволяет сообщению читать вход из другого S3-бакета:
// метаданные, статус и результат консьюмер всегда пишет в собственный bucket.
func (m Message) ValidateBucket(bucket string) error {
	raw := strings.TrimSpace(m.S3FileKey)
	if !strings.HasPrefix(raw, "s3://") {
		return nil
	}
	inputBucket, _, err := impjob.ParseS3Path(raw, bucket)
	if err != nil {
		return fmt.Errorf("%w: некорректный s3_file_key %q: %v", impjob.ErrPermanent, m.S3FileKey, err)
	}
	if bucket != "" && inputBucket != bucket {
		return fmt.Errorf("%w: s3_file_key указывает на другой bucket %q (ожидается %q)", impjob.ErrPermanent, inputBucket, bucket)
	}
	return nil
}

func (m Message) solutionPrefix() string {
	return fmt.Sprintf("users/%s/solutions/%s/", m.UserID, m.SolutionID)
}

// InputPath возвращает URI для S3InputSource.
func (m Message) InputPath(defaultBucket string) string {
	key := strings.TrimLeft(strings.TrimSpace(m.S3FileKey), "/")
	if strings.HasPrefix(key, "s3://") {
		return key
	}
	return fmt.Sprintf("s3://%s/%s", defaultBucket, key)
}

// MetadataObjectKey возвращает нормализованный ключ метаданных без ведущего
// слэша. Пустая строка означает отсутствие необязательных метаданных.
func (m Message) MetadataObjectKey() string {
	return strings.TrimLeft(strings.TrimSpace(m.MetadataKey), "/")
}

func (m Message) StatusKey() string {
	return m.solutionPrefix() + "status.json"
}

func (m Message) ResultKey() string {
	return m.solutionPrefix() + "results/Profiles.dat"
}

func validPathPart(v string) bool {
	if v == "" || v == "." || v == ".." {
		return false
	}
	for _, r := range v {
		if r == '/' || r == '\\' || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func validTaskID(v string) bool {
	if strings.TrimSpace(v) == "" {
		return false
	}
	for _, r := range v {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func hasParentSegment(key string) bool {
	for _, part := range strings.Split(key, "/") {
		if part == ".." || part == "." || part == "" {
			return true
		}
	}
	return false
}

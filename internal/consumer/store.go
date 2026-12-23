package consumer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"mtz_phoenix/internal/s3client"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

const maxControlObjectSize = 2 << 20 // status.json и metadata JSON

// Store — минимальный интерфейс к S3, нужный консьюмеру. Интерфейс облегчает
// тестирование обработки без реального S3-сервиса.
type Store interface {
	GetObject(ctx context.Context, key string) (data []byte, found bool, err error)
	PutObject(ctx context.Context, key string, data []byte, contentType, cacheControl string) error
	ObjectExists(ctx context.Context, key string) (bool, error)
}

// S3Store — реализация Store поверх S3-совместимого хранилища.
type S3Store struct {
	client *s3.Client
	bucket string
}

// NewS3Store создаёт клиент S3 из окружения/конфигурации MTZ.
func NewS3Store(ctx context.Context, cfg s3client.Config, bucket string) (*S3Store, error) {
	if strings.TrimSpace(bucket) == "" {
		return nil, errors.New("consumer: не задан AWS_S3_BUCKET_NAME")
	}
	client, err := s3client.New(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &S3Store{client: client, bucket: bucket}, nil
}

func (s *S3Store) GetObject(ctx context.Context, key string) ([]byte, bool, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("S3 GetObject %s: %w", key, err)
	}
	defer out.Body.Close()

	data, err := io.ReadAll(io.LimitReader(out.Body, maxControlObjectSize+1))
	if err != nil {
		return nil, false, fmt.Errorf("S3 чтение %s: %w", key, err)
	}
	if len(data) > maxControlObjectSize {
		return nil, false, fmt.Errorf("S3 объект %s больше %d байт", key, maxControlObjectSize)
	}
	return data, true, nil
}

func (s *S3Store) PutObject(ctx context.Context, key string, data []byte, contentType, cacheControl string) error {
	input := &s3.PutObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(data),
	}
	if contentType != "" {
		input.ContentType = aws.String(contentType)
	}
	if cacheControl != "" {
		input.CacheControl = aws.String(cacheControl)
	}
	if _, err := s.client.PutObject(ctx, input); err != nil {
		return fmt.Errorf("S3 PutObject %s: %w", key, err)
	}
	return nil
}

func (s *S3Store) ObjectExists(ctx context.Context, key string) (bool, error) {
	_, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err == nil {
		return true, nil
	}
	if isNotFound(err) {
		return false, nil
	}
	return false, fmt.Errorf("S3 HeadObject %s: %w", key, err)
}

func isNotFound(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NoSuchBucket", "NotFound":
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not found") || strings.Contains(msg, "nosuchkey") || strings.Contains(msg, "404")
}

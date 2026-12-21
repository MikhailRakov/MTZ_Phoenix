// Package s3client — построение клиента S3-совместимого хранилища из
// параметров окружения. Используется и для чтения входных данных
// (internal/impjob), и для хранилища задач/результатов (internal/impstore).
// Имена переменных окружения те же, что в MTZ_S: AWS_S3_ENDPOINT,
// AWS_S3_REGION, AWS_S3_BUCKET_NAME, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
// AWS_S3_PATH_STYLE.
package s3client

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Config — параметры доступа к S3.
type Config struct {
	Endpoint     string // например https://s3.selectel.ru
	Region       string // например ru-1; по умолчанию us-east-1
	Bucket       string // бакет по умолчанию (для s3:///key и STORAGE_BACKEND=s3)
	AccessKey    string
	SecretKey    string
	UsePathStyle bool // true — path-style адресация (MinIO, некоторые S3-совместимые хранилища)
}

// Enabled — заданы ли endpoint и ключи доступа к S3.
func (c Config) Enabled() bool {
	return c.Endpoint != "" && c.AccessKey != "" && c.SecretKey != ""
}

// New создаёт клиент S3. Регион по умолчанию us-east-1, повторы SDK — 1
// (повторную доставку сообщений делает RabbitMQ, а не SDK).
func New(ctx context.Context, c Config) (*s3.Client, error) {
	region := c.Region
	if region == "" {
		region = "us-east-1"
	}
	opts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(region),
		awsconfig.WithRetryMaxAttempts(1),
	}
	if c.AccessKey != "" || c.SecretKey != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(c.AccessKey, c.SecretKey, ""),
		))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("загрузка конфигурации AWS: %w", err)
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.Region = region
		if c.Endpoint != "" {
			o.BaseEndpoint = aws.String(c.Endpoint)
		}
		o.UsePathStyle = c.UsePathStyle
		// Контрольные суммы — только когда их требует операция: так совместимо
		// с MinIO/Selectel и не ломает ответы без x-amz-checksum-*.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	}), nil
}

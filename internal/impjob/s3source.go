package impjob

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"mtz_phoenix/internal/phoenix"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// maxInputSize — верхний предел размера сырых данных (как LocalInputSource).
const maxInputSize = 4 << 30 // 4 GiB

// S3Config — параметры доступа к S3-совместимому хранилищу для input_path
// вида s3://bucket/key. Имена переменных окружения такие же, как в MTZ_S
// (AWS_S3_ENDPOINT, AWS_S3_REGION, AWS_S3_BUCKET_NAME, AWS_ACCESS_KEY_ID,
// AWS_SECRET_ACCESS_KEY), поэтому сервисы используют один .env.
type S3Config struct {
	Endpoint     string // например https://s3.selectel.ru
	Region       string // например ru-1; по умолчанию us-east-1
	Bucket       string // бакет по умолчанию для путей s3:///key
	AccessKey    string
	SecretKey    string
	UsePathStyle bool // true — bucket/endpoint (MinIO, путь-стиль)
}

// S3InputSource загружает входные данные из S3 (s3://bucket/key).
// Клиент создаётся лениво при первом обращении (и переиспользуется).
type S3InputSource struct {
	Cfg S3Config

	once   sync.Once
	client *s3.Client
	cerr   error
}

// NewS3InputSource — конструктор; пустой Endpoint/креды → ошибка при Load.
func NewS3InputSource(cfg S3Config) *S3InputSource { return &S3InputSource{Cfg: cfg} }

func (s *S3InputSource) getClient(ctx context.Context) (*s3.Client, error) {
	s.once.Do(func() {
		region := s.Cfg.Region
		if region == "" {
			region = "us-east-1"
		}
		opts := []func(*awsconfig.LoadOptions) error{
			awsconfig.WithRegion(region),
			awsconfig.WithRetryMaxAttempts(1),
		}
		if s.Cfg.AccessKey != "" || s.Cfg.SecretKey != "" {
			opts = append(opts, awsconfig.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(s.Cfg.AccessKey, s.Cfg.SecretKey, ""),
			))
		}
		awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
		if err != nil {
			s.cerr = fmt.Errorf("загрузка конфигурации AWS: %w", err)
			return
		}
		s.client = s3.NewFromConfig(awsCfg, func(o *s3.Options) {
			o.Region = region
			if s.Cfg.Endpoint != "" {
				o.BaseEndpoint = aws.String(s.Cfg.Endpoint)
			}
			o.UsePathStyle = s.Cfg.UsePathStyle
		})
	})
	return s.client, s.cerr
}

// ParseS3Path разбирает s3://bucket/key (или s3:///key — бакет по умолчанию).
// Возвращает ErrPermanent при некорректном пути.
func ParseS3Path(inputPath, defaultBucket string) (bucket, key string, err error) {
	p := strings.TrimPrefix(inputPath, "s3://")
	slash := strings.Index(p, "/")
	if slash < 0 {
		return "", "", fmt.Errorf("%w: некорректный путь %q (ожидается s3://bucket/key)", ErrPermanent, inputPath)
	}
	bucket, key = p[:slash], p[slash+1:]
	key = strings.TrimLeft(key, "/")
	if bucket == "" {
		bucket = defaultBucket
	}
	if bucket == "" {
		return "", "", fmt.Errorf("%w: в пути %q не указан бакет и не задан AWS_S3_BUCKET_NAME", ErrPermanent, inputPath)
	}
	if key == "" {
		return "", "", fmt.Errorf("%w: пустой ключ в пути %q", ErrPermanent, inputPath)
	}
	return bucket, key, nil
}

// Load читает объект s3://bucket/key. Не найденный объект/бакет считается
// временной ошибкой (как отсутствующий локальный файл) — повтор через retry
// может помочь, если загрузка ещё дозаписывается.
func (s *S3InputSource) Load(ctx context.Context, inputPath string) (string, []byte, error) {
	bucket, key, err := ParseS3Path(inputPath, s.Cfg.Bucket)
	if err != nil {
		return "", nil, err
	}
	client, err := s.getClient(ctx)
	if err != nil {
		return "", nil, fmt.Errorf("%w: S3: %v", ErrPermanent, err)
	}
	out, err := client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return "", nil, classifyS3Error(err, bucket, key)
	}
	defer out.Body.Close()
	data, err := io.ReadAll(io.LimitReader(out.Body, maxInputSize+1))
	if err != nil {
		return "", nil, fmt.Errorf("%w: чтение s3://%s/%s: %v", ErrTransient, bucket, key, err)
	}
	if int64(len(data)) > maxInputSize {
		return "", nil, fmt.Errorf("%w: объект s3://%s/%s больше %d байт", ErrPermanent, bucket, key, int64(maxInputSize))
	}
	return phoenix.BaseName(key), data, nil
}

// classifyS3Error переводит ошибку AWS SDK в ErrPermanent/ErrTransient.
func classifyS3Error(err error, bucket, key string) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: чтение s3://%s/%s: %v", ErrTransient, bucket, key, err)
	}
	var ae smithy.APIError
	if errors.As(err, &ae) {
		switch ae.ErrorCode() {
		case "NoSuchKey", "NoSuchBucket", "NotFound":
			return fmt.Errorf("%w: объект s3://%s/%s не найден: %v", ErrTransient, bucket, key, err)
		case "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch", "AuthorizationHeaderMalformed",
			"ExpiredToken", "InvalidToken":
			return fmt.Errorf("%w: доступ к s3://%s/%s запрещён: %v", ErrPermanent, bucket, key, err)
		}
	}
	return fmt.Errorf("%w: загрузка s3://%s/%s: %v", ErrTransient, bucket, key, err)
}

// MultiInputSource — выбор источника по схеме input_path: s3:// → S3,
// иначе локальный путь/file:// (LocalInputSource).
type MultiInputSource struct {
	S3 *S3InputSource
}

// NewInputSource собирает MultiInputSource из конфигурации S3 (может быть пустой).
func NewInputSource(cfg S3Config) MultiInputSource {
	return MultiInputSource{S3: &S3InputSource{Cfg: cfg}}
}

// Enabled — настроен ли доступ к S3 (задан endpoint и ключи).
func (c S3Config) Enabled() bool {
	return c.Endpoint != "" && c.AccessKey != "" && c.SecretKey != ""
}

// Load реализует InputSource.
func (m MultiInputSource) Load(ctx context.Context, inputPath string) (string, []byte, error) {
	if strings.HasPrefix(inputPath, "s3://") {
		if m.S3 == nil || !m.S3.Cfg.Enabled() {
			return "", nil, fmt.Errorf("%w: S3 не настроен (задайте AWS_S3_ENDPOINT, AWS_S3_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)", ErrPermanent)
		}
		return m.S3.Load(ctx, inputPath)
	}
	return LocalInputSource{}.Load(ctx, inputPath)
}

package impstore

import (
	"context"
	"fmt"
	"strings"

	"mtz_phoenix/internal/s3client"
)

// NewStore создаёт хранилище задач/результатов по конфигурации:
// backend="s3" → S3Store (общий бакет для нескольких экземпляров API/консьюмера),
// иначе ("" / "file" / "fs") → FileStore в каталоге dir.
func NewStore(ctx context.Context, backend, dir, s3Prefix string, s3cfg s3client.Config) (Store, error) {
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "s3":
		return NewS3Store(ctx, s3cfg, s3Prefix)
	case "", "file", "fs", "local":
		return NewFileStore(dir)
	default:
		return nil, fmt.Errorf("impstore: неизвестный STORAGE_BACKEND %q (ожидается file или s3)", backend)
	}
}

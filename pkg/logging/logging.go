// Package logging — единая настройка логгера для сервисов MTZ_Phoenix.
// Использует logrus, как и остальные Go-сервисы проекта (MTZ_S/pkg/logging).
package logging

import (
	"io"
	"os"
	"sync"

	"github.com/sirupsen/logrus"
)

var (
	once   sync.Once
	logger *logrus.Logger
)

// Setup инициализирует глобальный логгер.
// Уровень задаётся переменной окружения LOG_LEVEL (debug|info|warn|error),
// по умолчанию info. Формат — текстовый (как в MTZ_S).
func Setup() *logrus.Logger {
	once.Do(func() {
		logger = logrus.New()
		logger.SetOutput(io.MultiWriter(os.Stdout))
		logger.SetFormatter(&logrus.TextFormatter{
			FullTimestamp: true,
			DisableColors: true,
		})
		level, err := logrus.ParseLevel(os.Getenv("LOG_LEVEL"))
		if err != nil {
			level = logrus.InfoLevel
		}
		logger.SetLevel(level)
	})
	return logger
}

// GetLogger возвращает глобальный логгер (инициализирует при первом вызове).
func GetLogger() *logrus.Logger {
	if logger == nil {
		return Setup()
	}
	return logger
}

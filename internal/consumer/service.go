package consumer

import (
	"context"
	"errors"
	"fmt"

	"mtz_phoenix/internal/impjob"

	"github.com/sirupsen/logrus"
)

// Processor — часть impjob.Processor, необходимая консьюмеру.
type Processor interface {
	Convert(ctx context.Context, inputPath string, params impjob.Params) (*impjob.Result, error)
}

// Outcome определяет подтверждение сообщения RabbitMQ.
type Outcome struct {
	Ack       bool
	Requeue   bool
	Status    string
	Skipped   bool
	ResultKey string
}

// Service — обработчик одной задачи phoenix_conversion_tasks.
type Service struct {
	Store     Store
	Processor Processor
	Bucket    string
	Logger    *logrus.Logger
}

func NewService(store Store, processor Processor, bucket string, logger *logrus.Logger) *Service {
	if logger == nil {
		logger = logrus.StandardLogger()
	}
	return &Service{
		Store:     store,
		Processor: processor,
		Bucket:    bucket,
		Logger:    logger,
	}
}

// Handle выполняет преобразование и выбирает судьбу сообщения:
//   - успех/дубликат/permanent failure → Ack;
//   - временная ошибка первой доставки → Requeue после паузы в runner;
//   - временная ошибка повторной доставки → failed + Ack (без бесконечного цикла).
func (s *Service) Handle(ctx context.Context, msg Message, redelivered bool) (Outcome, error) {
	log := s.Logger.WithFields(logrus.Fields{
		"task_id":  msg.TaskID,
		"user_id":  msg.UserID,
		"solution": msg.SolutionID,
	})
	if err := msg.Validate(); err != nil {
		s.reportInvalid(ctx, msg, err, log)
		return Outcome{Ack: true, Status: statusFailed}, err
	}
	if err := msg.ValidateBucket(s.Bucket); err != nil {
		s.reportInvalid(ctx, msg, err, log)
		return Outcome{Ack: true, Status: statusFailed}, err
	}

	rep := newReporter(s.Store, msg, log)
	stopHeartbeat := rep.startHeartbeat(ctx)
	defer stopHeartbeat()

	duplicate, err := s.isCompletedDuplicate(ctx, msg)
	if err != nil {
		return s.failed(ctx, rep, err, redelivered, log)
	}
	if duplicate {
		log.Info("phoenix consumer: задача уже завершена, сообщение подтверждено без пересчёта")
		return Outcome{Ack: true, Status: statusCompleted, Skipped: true, ResultKey: msg.ResultKey()}, nil
	}

	rep.setStage(ctx, stageValidating, 0, "Проверка метаданных Phoenix")
	params := msg.Params
	if msg.MetadataKey != "" {
		metadataKey := msg.MetadataObjectKey()
		metaData, found, getErr := s.Store.GetObject(ctx, metadataKey)
		if getErr != nil {
			return s.failed(ctx, rep, transientError("загрузка %s: %v", metadataKey, getErr), redelivered, log)
		}
		if !found {
			// MTZ_S считает ошибку сохранения metadata нефатальной, но всё
			// равно передаёт ключ в сообщении. Конвертируем по данным .TBL.
			log.Warnf("phoenix consumer: metadata_key %s не найден; используем исходный .TBL", metadataKey)
		} else {
			var warnings []string
			params, warnings, err = applyMetadata(params, metaData)
			for _, warning := range warnings {
				log.Warn(warning)
			}
			if err != nil {
				return s.failed(ctx, rep, err, redelivered, log)
			}
		}
	}
	if err := params.Validate(); err != nil {
		return s.failed(ctx, rep, err, redelivered, log)
	}

	rep.setStage(ctx, stageDownloading, 1, "Загрузка архива Phoenix из хранилища")
	rep.setStage(ctx, stageConverting, 2, "Преобразование временных рядов в импеданс")
	res, err := s.Processor.Convert(ctx, msg.InputPath(s.Bucket), params)
	if err != nil {
		return s.failed(ctx, rep, err, redelivered, log)
	}
	if res == nil || res.ProfilesDat == "" {
		return s.failed(ctx, rep, fmt.Errorf("%w: преобразование вернуло пустой Profiles.dat", impjob.ErrPermanent), redelivered, log)
	}

	rep.setStage(ctx, stageUploading, 4, "Загрузка Profiles.dat в хранилище")
	resultKey := msg.ResultKey()
	if err := s.Store.PutObject(
		ctx,
		resultKey,
		[]byte(res.ProfilesDat),
		"text/plain; charset=utf-8",
		"",
	); err != nil {
		return s.failed(ctx, rep, transientError("загрузка результата %s: %v", resultKey, err), redelivered, log)
	}

	if err := rep.complete(ctx, resultKey); err != nil {
		return s.failed(ctx, rep, transientError("сохранение completed-статуса: %v", err), redelivered, log)
	}
	log.WithFields(logrus.Fields{
		"stations": len(res.Used),
		"periods":  res.Header.PeriodsCount,
		"rows":     res.Header.Rows,
		"bytes":    res.Header.Bytes,
	}).Info("phoenix consumer: Profiles.dat готов")
	return Outcome{Ack: true, Status: statusCompleted, ResultKey: resultKey}, nil
}

func (s *Service) isCompletedDuplicate(ctx context.Context, msg Message) (bool, error) {
	data, found, err := s.Store.GetObject(ctx, msg.StatusKey())
	if err != nil {
		return false, transientError("чтение %s: %v", msg.StatusKey(), err)
	}
	if !found {
		return false, nil
	}
	status, err := readStatus(data)
	if err != nil {
		// Повреждённый status.json не должен навсегда блокировать пересчёт.
		s.Logger.Warn(err)
		return false, nil
	}
	if status.TaskID != msg.TaskID || status.Status != statusCompleted {
		return false, nil
	}
	key := status.ResultKey
	if key == "" {
		key = msg.ResultKey()
	}
	exists, err := s.Store.ObjectExists(ctx, key)
	if err != nil {
		return false, transientError("проверка результата %s: %v", key, err)
	}
	return exists, nil
}

func (s *Service) failed(
	ctx context.Context,
	rep *reporter,
	cause error,
	redelivered bool,
	log *logrus.Entry,
) (Outcome, error) {
	if ctx.Err() != nil {
		return Outcome{Requeue: true}, cause
	}
	if errors.Is(cause, impjob.ErrPermanent) {
		if err := rep.fail(ctx, cause, false); err != nil {
			log.Warnf("phoenix consumer: запись failed-статуса: %v", err)
		}
		log.Errorf("phoenix consumer: постоянная ошибка: %v", cause)
		return Outcome{Ack: true, Status: statusFailed}, cause
	}
	if !redelivered {
		if err := rep.queuedRetry(ctx, cause); err != nil {
			log.Warnf("phoenix consumer: запись статуса retry: %v", err)
		}
		log.Warnf("phoenix consumer: временная ошибка, сообщение будет возвращено в очередь: %v", cause)
		return Outcome{Requeue: true, Status: statusQueued}, cause
	}
	if err := rep.fail(ctx, cause, false); err != nil {
		log.Warnf("phoenix consumer: запись failed-статуса: %v", err)
	}
	log.Errorf("phoenix consumer: временная ошибка повторной доставки: %v", cause)
	return Outcome{Ack: true, Status: statusFailed}, cause
}

func (s *Service) reportInvalid(ctx context.Context, msg Message, cause error, log *logrus.Entry) {
	if !validPathPart(msg.UserID) || !validPathPart(msg.SolutionID) || !validTaskID(msg.TaskID) {
		return
	}
	rep := newReporter(s.Store, msg, log)
	if err := rep.fail(ctx, cause, false); err != nil {
		log.Warnf("phoenix consumer: запись failed-статуса для некорректной задачи: %v", err)
	}
}

func transientError(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{impjob.ErrTransient}, args...)...)
}

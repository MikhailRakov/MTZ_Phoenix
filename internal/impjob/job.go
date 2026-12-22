// Package impjob — модели сообщений очереди impedance_queue, валидация задач и
// их обработка: загрузка сырых данных → распознавание архива Phoenix →
// спектры импеданса → Profiles.dat → сохранение результата.
package impjob

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mtz_phoenix/internal/impedance"
	"mtz_phoenix/internal/impstore"
	"mtz_phoenix/internal/phoenix"

	"github.com/sirupsen/logrus"
)

// Ошибки обработки.
var (
	// ErrPermanent — постоянная ошибка (данные/формат/параметры): повтор не
	// поможет, сообщение подтверждается и задача помечается failed.
	ErrPermanent = errors.New("impjob: permanent error")
	// ErrTransient — временная ошибка (сеть/диск/S3): сообщение уходит в retry.
	ErrTransient = errors.New("impjob: transient error")
)

// Параметры обработки по умолчанию.
const (
	DefaultOverlap        = 0.5
	DefaultImpedanceScale = impedance.IMPEDANCE_TO_AP3DMT
	DefaultMaxRetry       = 5
	DefaultTTL            = 5 * time.Minute
)

// DefaultRetryDelays — задержки TTL-retry-очереди (5s, 15s, 45s, 2m, 5m).
var DefaultRetryDelays = []time.Duration{5 * time.Second, 15 * time.Second, 45 * time.Second, 2 * time.Minute, 5 * time.Minute}

// Message — сообщение очереди impedance_queue.
type Message struct {
	TaskID      string `json:"task_id"`
	InputPath   string `json:"input_path"`
	Params      Params `json:"params"`
	CallbackURL string `json:"callback_url,omitempty"`
	Attempt     int    `json:"attempt,omitempty"` // заполняется консьюмером при retry
}

// Params — параметры обработки из сообщения.
type Params struct {
	SamplingRate  float64  `json:"sampling_rate,omitempty"`
	NotchFreq     float64  `json:"notch_freq,omitempty"`
	SegmentLength int      `json:"segment_length,omitempty"`
	RobustMethod  string   `json:"robust_method,omitempty"`
	Overlap       *float64 `json:"overlap,omitempty"`
	Rotation      float64  `json:"rotation,omitempty"`
	Stations      []string `json:"stations,omitempty"` // фильтр станций по коду
	Header        string   `json:"header,omitempty"`
	// CoordinateOverrides — правки координат станций из формы импорта:
	// ключ — код станции (например "1332813A"), значения — поля, которые
	// пользователь исправил перед отправкой архива.
	CoordinateOverrides map[string]impedance.CoordOverride `json:"coordinate_overrides,omitempty"`
}

// WindowSizeEff — итоговый размер окна FFT (0 → авто).
func (p Params) WindowSizeEff() int {
	if p.SegmentLength > 0 {
		return p.SegmentLength
	}
	return 0
}

// Validate проверяет параметры задачи. Возвращает ErrPermanent при ошибке.
func (p Params) Validate() error {
	if p.SamplingRate < 0 {
		return fmt.Errorf("%w: sampling_rate должен быть > 0", ErrPermanent)
	}
	if p.NotchFreq < 0 {
		return fmt.Errorf("%w: notch_freq не может быть отрицательным", ErrPermanent)
	}
	if p.Rotation < -360 || p.Rotation > 360 {
		return fmt.Errorf("%w: rotation вне диапазона [-360, 360]", ErrPermanent)
	}
	if p.Overlap != nil && (*p.Overlap < 0 || *p.Overlap > 0.95) {
		return fmt.Errorf("%w: overlap должен быть в [0, 0.95]", ErrPermanent)
	}
	if ws := p.WindowSizeEff(); ws != 0 {
		if ws < 16 {
			return fmt.Errorf("%w: segment_length должен быть степенью двойки ≥ 16 (получено %d)", ErrPermanent, ws)
		}
		if ws&(ws-1) != 0 {
			return fmt.Errorf("%w: segment_length должен быть степенью двойки (получено %d)", ErrPermanent, ws)
		}
	}
	switch p.RobustMethod {
	case "", "none", "ols", "mahalanobis":
	default:
		return fmt.Errorf("%w: robust_method %q не поддерживается (none|ols|mahalanobis)", ErrPermanent, p.RobustMethod)
	}
	for id, co := range p.CoordinateOverrides {
		if co.Latitude != nil && (*co.Latitude < -90 || *co.Latitude > 90) {
			return fmt.Errorf("%w: широта станции %s вне диапазона [-90, 90]", ErrPermanent, id)
		}
		if co.Longitude != nil && (*co.Longitude < -180 || *co.Longitude > 180) {
			return fmt.Errorf("%w: долгота станции %s вне диапазона [-180, 180]", ErrPermanent, id)
		}
	}
	return nil
}

// Validate проверяет обязательные поля сообщения.
func (m Message) Validate() error {
	if strings.TrimSpace(m.TaskID) == "" {
		return fmt.Errorf("%w: пустой task_id", ErrPermanent)
	}
	if !impstore.ValidID(m.TaskID) {
		return fmt.Errorf("%w: некорректный task_id %q", ErrPermanent, m.TaskID)
	}
	if strings.TrimSpace(m.InputPath) == "" {
		return fmt.Errorf("%w: пустой input_path", ErrPermanent)
	}
	return m.Params.Validate()
}

// DecodeMessage разбирает JSON сообщения очереди.
func DecodeMessage(data []byte) (Message, error) {
	var m Message
	if err := json.Unmarshal(data, &m); err != nil {
		return m, fmt.Errorf("%w: некорректный JSON сообщения: %v", ErrPermanent, err)
	}
	if err := m.Validate(); err != nil {
		return m, err
	}
	return m, nil
}

// EncodeMessage сериализует сообщение.
func EncodeMessage(m Message) ([]byte, error) { return json.Marshal(m) }

// ComplexJSON — комплексное число в JSON.
type ComplexJSON struct {
	Re float64 `json:"re"`
	Im float64 `json:"im"`
}

// StationResult — тензор станции на сетке периодов, в единицах AP3DMT
// ([V/m]/[T], конвенция exp(-i*w*t)), с той же шкалой, что и Profiles.dat.
type StationResult struct {
	Code    string               `json:"code"`
	Lat     float64              `json:"lat"`
	Lon     float64              `json:"lon"`
	X       float64              `json:"x"`
	Y       float64              `json:"y"`
	Z       float64              `json:"z"`
	Periods []float64            `json:"periods"`
	Zxx     []ComplexJSON        `json:"zxx"`
	Zxy     []ComplexJSON        `json:"zxy"`
	Zyx     []ComplexJSON        `json:"zyx"`
	Zyy     []ComplexJSON        `json:"zyy"`
	Error   []map[string]float64 `json:"error,omitempty"`
	Coh     []map[string]float64 `json:"coherence,omitempty"`
}

// UnrecognizedInfo — нераспознанный файл архива.
type UnrecognizedInfo struct {
	Name   string `json:"name"`
	Reason string `json:"reason"`
}

// ProfilesHeader — описание структуры Profiles.dat.
type ProfilesHeader struct {
	PeriodsCount int       `json:"periods_count"`
	Stations     []string  `json:"stations"`
	Rows         int       `json:"rows"`
	Bytes        int       `json:"bytes"`
	Scale        float64   `json:"scale"`
	Periods      []float64 `json:"periods,omitempty"`
}

// Result — результат обработки задачи (сохраняется как results/<task_id>.json).
type Result struct {
	TaskID       string                 `json:"task_id"`
	Status       string                 `json:"status"`
	InputName    string                 `json:"input_name,omitempty"`
	Stations     []StationResult        `json:"stations"`
	ProfilesDat  string                 `json:"profiles_dat"`
	Header       ProfilesHeader         `json:"header"`
	Warnings     []string               `json:"warnings,omitempty"`
	Notes        []string               `json:"notes,omitempty"`
	Used         []string               `json:"used_stations,omitempty"`
	Skipped      []impstore.SkippedInfo `json:"skipped_stations,omitempty"`
	Unrecognized []UnrecognizedInfo     `json:"unrecognized,omitempty"`
	CreatedAt    time.Time              `json:"created_at"`
	CompletedAt  time.Time              `json:"completed_at"`
	DurationSec  float64                `json:"duration_sec"`
}

// ---------------------------------------------------------------------------
// Загрузка входных данных
// ---------------------------------------------------------------------------

// InputSource читает сырые данные по input_path (локальный путь / file://).
type InputSource interface {
	Load(ctx context.Context, inputPath string) (name string, data []byte, err error)
}

// LocalInputSource — локальные файлы (архив zip/tar или одиночный файл) и file://.
// Каталог передаётся как zip-архив, упакованный на лету в памяти.
type LocalInputSource struct{}

func (LocalInputSource) Load(ctx context.Context, inputPath string) (string, []byte, error) {
	p := strings.TrimPrefix(inputPath, "file://")
	if p == "" {
		return "", nil, fmt.Errorf("%w: пустой путь", ErrPermanent)
	}
	if i := strings.Index(p, "://"); i > 0 {
		return "", nil, fmt.Errorf("%w: схема %q не поддерживается (нужен локальный путь или file://)", ErrTransient, p[:i])
	}
	info, err := os.Stat(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil, fmt.Errorf("%w: вход не найден: %s", ErrTransient, p)
		}
		return "", nil, fmt.Errorf("%w: не удалось открыть %s: %v", ErrTransient, p, err)
	}
	if info.IsDir() {
		entries, err := phoenix.ExpandDirectory(p)
		if err != nil {
			return "", nil, fmt.Errorf("%w: не удалось прочитать каталог %s: %v", ErrTransient, p, err)
		}
		data, err := phoenix.ZipEntries(entries)
		if err != nil {
			return "", nil, fmt.Errorf("%w: упаковка каталога %s: %v", ErrTransient, p, err)
		}
		return phoenix.BaseName(p) + ".zip", data, nil
	}
	if info.Size() > 4<<30 {
		return "", nil, fmt.Errorf("%w: файл слишком большой: %d байт", ErrPermanent, info.Size())
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return "", nil, fmt.Errorf("%w: чтение %s: %v", ErrTransient, p, err)
	}
	return filepath.Base(p), data, nil
}

// ---------------------------------------------------------------------------
// Обработка задачи
// ---------------------------------------------------------------------------

// CallbackFunc — уведомление о завершении задачи (HTTP POST callback_url).
type CallbackFunc func(ctx context.Context, url, taskID, status string) error

// HTTPCallback возвращает CallbackFunc, который делает HTTP POST на callback_url
// с JSON {"task_id","status"}; при secret != "" добавляет заголовок X-Callback-Secret.
// Таймаут — 10 с; ошибка возвращается вызывающему (логируется, но не валит задачу).
func HTTPCallback(secret string) CallbackFunc {
	return func(ctx context.Context, url, taskID, status string) error {
		body, err := json.Marshal(map[string]string{"task_id": taskID, "status": status})
		if err != nil {
			return err
		}
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(cctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		if secret != "" {
			req.Header.Set("X-Callback-Secret", secret)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("callback вернул HTTP %d", resp.StatusCode)
		}
		return nil
	}
}

// Processor — исполнитель задачи.
type Processor struct {
	Store    impstore.Store
	Source   InputSource
	Logger   *logrus.Logger
	Now      func() time.Time
	Callb    CallbackFunc
	TTL      time.Duration
	MaxRetry int
	Retry    []time.Duration
	Scale    float64
}

// NewProcessor — конструктор с дефолтами (FileStore-совместимый Store передаёт вызывающий).
func NewProcessor(store impstore.Store, logger *logrus.Logger) *Processor {
	return &Processor{
		Store: store, Source: LocalInputSource{}, Logger: logger, Now: time.Now,
		MaxRetry: DefaultMaxRetry, TTL: DefaultTTL, Retry: DefaultRetryDelays,
	}
}

// ProcessOutcome — что делать с сообщением после обработки.
type ProcessOutcome struct {
	Ack        bool          // подтвердить сообщение
	Retry      bool          // отправить в retry-очередь с задержкой RetryDelay
	RetryDelay time.Duration // задержка перед повтором
	Dead       bool          // в DLX-очередь (исчерпаны попытки)
	Status     string        // итоговый статус задачи
}

func (p *Processor) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func (p *Processor) log() *logrus.Logger {
	if p.Logger != nil {
		return p.Logger
	}
	return logrus.StandardLogger()
}

func (p *Processor) maxRetry() int {
	if p.MaxRetry > 0 {
		return p.MaxRetry
	}
	return DefaultMaxRetry
}

func (p *Processor) ttl() time.Duration {
	if p.TTL > 0 {
		return p.TTL
	}
	return DefaultTTL
}

func (p *Processor) retryDelay(retryIndex int) time.Duration {
	delays := p.Retry
	if len(delays) == 0 {
		delays = DefaultRetryDelays
	}
	if retryIndex < 0 {
		retryIndex = 0
	}
	if retryIndex >= len(delays) {
		retryIndex = len(delays) - 1
	}
	return delays[retryIndex]
}

func (p *Processor) scale() float64 {
	if p.Scale > 0 {
		return p.Scale
	}
	return DefaultImpedanceScale
}

// Handle обрабатывает одно сообщение очереди (идемпотентно по task_id):
//   - задача уже done → подтвердить без пересчёта;
//   - свежая processing (другой воркер) → подтвердить, не трогать;
//   - иначе → пометить processing, выполнить обработку, сохранить результат.
func (p *Processor) Handle(ctx context.Context, msg Message) (ProcessOutcome, error) {
	if err := msg.Validate(); err != nil {
		return ProcessOutcome{Ack: true, Status: impstore.StatusFailed}, err
	}
	base := p.log()
	log := base.WithField("task_id", msg.TaskID)

	cur, err := p.Store.Get(ctx, msg.TaskID)
	if err != nil {
		if !errors.Is(err, impstore.ErrNotFound) {
			return ProcessOutcome{}, fmt.Errorf("%w: чтение задачи: %v", ErrTransient, err)
		}
		now := p.now().UTC()
		cur = &impstore.Task{
			TaskID: msg.TaskID, Status: impstore.StatusPending, InputPath: msg.InputPath,
			Params: paramsToMap(msg.Params), CallbackURL: msg.CallbackURL, CreatedAt: now, UpdatedAt: now,
		}
		if err := p.Store.Create(ctx, cur); err != nil && !errors.Is(err, impstore.ErrConflict) {
			return ProcessOutcome{}, fmt.Errorf("%w: создание задачи: %v", ErrTransient, err)
		}
	}

	if cur.Status == impstore.StatusDone {
		log.Infof("уже done — пропускаю")
		return ProcessOutcome{Ack: true, Status: impstore.StatusDone}, nil
	}
	if cur.Status == impstore.StatusProcessing && cur.UpdatedAt.After(p.now().Add(-p.ttl())) {
		log.Infof("обрабатывается другим воркером (updated %s) — пропускаю", cur.UpdatedAt.Format(time.RFC3339))
		return ProcessOutcome{Ack: true, Status: impstore.StatusProcessing}, nil
	}

	// Атомарно занимаем задачу.
	claimed := false
	attempts := 0
	_, err = p.Store.Update(ctx, msg.TaskID, func(t *impstore.Task) error {
		if t.Status == impstore.StatusDone {
			return impstore.ErrConflict
		}
		if t.Status == impstore.StatusProcessing && t.UpdatedAt.After(p.now().Add(-p.ttl())) {
			return impstore.ErrConflict
		}
		t.Status = impstore.StatusProcessing
		t.Attempts++
		t.Error = ""
		t.PermanentErr = false
		if t.CreatedAt.IsZero() {
			t.CreatedAt = p.now().UTC()
		}
		if t.Params == nil {
			t.Params = paramsToMap(msg.Params)
		}
		if t.InputPath == "" {
			t.InputPath = msg.InputPath
		}
		if t.CallbackURL == "" {
			t.CallbackURL = msg.CallbackURL
		}
		attempts = t.Attempts
		claimed = true
		return nil
	})
	if err != nil {
		if errors.Is(err, impstore.ErrConflict) {
			log.Infof("гонка: задача уже взята другим воркером или завершена — пропускаю")
			return ProcessOutcome{Ack: true, Status: impstore.StatusProcessing}, nil
		}
		return ProcessOutcome{}, fmt.Errorf("%w: захват задачи: %v", ErrTransient, err)
	}
	if !claimed {
		return ProcessOutcome{Ack: true}, nil
	}
	msg.Attempt = attempts
	log.Infof("начало обработки (попытка %d)", attempts)

	start := p.now()
	res, werr := p.execute(ctx, msg)
	dur := p.now().Sub(start)

	if werr != nil {
		isPerm := errors.Is(werr, ErrPermanent)
		exhausted := !isPerm && attempts >= p.maxRetry()
		_, _ = p.Store.Update(ctx, msg.TaskID, func(t *impstore.Task) error {
			t.Error = werr.Error()
			t.PermanentErr = isPerm
			if isPerm || exhausted {
				t.Status = impstore.StatusFailed
				now := p.now().UTC()
				t.CompletedAt = &now
			} else {
				t.Status = impstore.StatusPending
			}
			return nil
		})
		log.Warnf("ошибка обработки (%.1f с): %v (permanent=%v exhausted=%v)", dur.Seconds(), werr, isPerm, exhausted)
		if isPerm || exhausted {
			p.fireCallback(ctx, msg.CallbackURL, msg.TaskID, impstore.StatusFailed)
		}
		switch {
		case isPerm:
			return ProcessOutcome{Ack: true, Status: impstore.StatusFailed}, nil
		case exhausted:
			return ProcessOutcome{Dead: true, Ack: true, Status: impstore.StatusFailed}, nil
		default:
			return ProcessOutcome{Retry: true, RetryDelay: p.retryDelay(attempts - 1), Status: impstore.StatusPending}, nil
		}
	}

	if err := p.saveResult(ctx, msg, res, start, dur); err != nil {
		log.Errorf("сохранение результата: %v", err)
		_, _ = p.Store.Update(ctx, msg.TaskID, func(t *impstore.Task) error {
			t.Error = err.Error()
			t.Status = impstore.StatusPending
			return nil
		})
		if attempts >= p.maxRetry() {
			_, _ = p.Store.Update(ctx, msg.TaskID, func(t *impstore.Task) error {
				t.Status = impstore.StatusFailed
				now := p.now().UTC()
				t.CompletedAt = &now
				return nil
			})
			p.fireCallback(ctx, msg.CallbackURL, msg.TaskID, impstore.StatusFailed)
			return ProcessOutcome{Dead: true, Ack: true, Status: impstore.StatusFailed}, nil
		}
		return ProcessOutcome{Retry: true, RetryDelay: p.retryDelay(attempts - 1), Status: impstore.StatusPending}, nil
	}
	log.Infof("готово за %.1f с: станций %d, периодов %d, строк %d, %d байт", dur.Seconds(), len(res.Used), res.Header.PeriodsCount, res.Header.Rows, res.Header.Bytes)
	p.fireCallback(ctx, msg.CallbackURL, msg.TaskID, impstore.StatusDone)
	return ProcessOutcome{Ack: true, Status: impstore.StatusDone}, nil
}

func paramsToMap(p Params) map[string]any {
	m := map[string]any{}
	if p.SamplingRate != 0 {
		m["sampling_rate"] = p.SamplingRate
	}
	if p.NotchFreq != 0 {
		m["notch_freq"] = p.NotchFreq
	}
	if p.SegmentLength != 0 {
		m["segment_length"] = p.SegmentLength
	}
	if p.RobustMethod != "" {
		m["robust_method"] = p.RobustMethod
	}
	if p.Overlap != nil {
		m["overlap"] = *p.Overlap
	}
	if p.Rotation != 0 {
		m["rotation"] = p.Rotation
	}
	if len(p.Stations) > 0 {
		m["stations"] = append([]string(nil), p.Stations...)
	}
	if p.Header != "" {
		m["header"] = p.Header
	}
	if len(p.CoordinateOverrides) > 0 {
		m["coordinate_overrides"] = p.CoordinateOverrides
	}
	return m
}

func (p *Processor) fireCallback(ctx context.Context, url, taskID, status string) {
	if url == "" || p.Callb == nil {
		return
	}
	if err := p.Callb(ctx, url, taskID, status); err != nil {
		p.log().Warnf("callback %s для %s: %v", url, taskID, err)
	}
}

// Convert выполняет преобразование входа Phoenix в Profiles.dat (Result) без
// очереди и без сохранения задачи в хранилище. Используется автономным
// консьюмером (cmd/consumer).
func (p *Processor) Convert(ctx context.Context, inputPath string, params Params) (*Result, error) {
	if err := params.Validate(); err != nil {
		return nil, err
	}
	return p.execute(ctx, Message{TaskID: "convert", InputPath: inputPath, Params: params})
}

// execute — сам расчёт: загрузка → архивы → Profiles.dat.
func (p *Processor) execute(ctx context.Context, msg Message) (*Result, error) {
	if msg.Params.RobustMethod == "mahalanobis" {
		// В эталонной JS-оценке нет robust-перевзвешивания; параметр принимается
		// для совместимости с форматом сообщения. Значение сохраняется в задаче.
	}
	src := p.Source
	if src == nil {
		src = LocalInputSource{}
	}
	name, data, err := src.Load(ctx, msg.InputPath)
	if err != nil {
		return nil, err
	}
	entries, err := phoenix.ExpandArchive(name, data)
	if err != nil {
		return nil, fmt.Errorf("%w: не удалось распаковать архив %s: %v", ErrPermanent, name, err)
	}
	parsed := impedance.ParsePhoenixArchive(entries)
	if len(parsed.Stations) == 0 {
		return nil, fmt.Errorf("%w: в архиве %s не найдено станций Phoenix (ожидаются *.TBL, *.TS2..TS5, *.CLC/CLB)", ErrPermanent, name)
	}
	opts := impedance.GenerateOpts{
		Spectra: impedance.SpectraOpts{
			WindowSize: msg.Params.WindowSizeEff(),
			Overlap:    msg.Params.Overlap,
			Rotation:   msg.Params.Rotation,
		},
		ImpedanceScale: p.scale(),
		Header:         msg.Params.Header,
	}
	if len(msg.Params.CoordinateOverrides) > 0 {
		overrides := make(map[string]impedance.CoordOverride, len(msg.Params.CoordinateOverrides))
		for id, co := range msg.Params.CoordinateOverrides {
			overrides[strings.ToUpper(strings.TrimSpace(id))] = co
		}
		opts.CoordinateOverrides = overrides
	}
	if len(msg.Params.Stations) > 0 {
		allow := map[string]bool{}
		for _, s := range msg.Params.Stations {
			allow[strings.ToUpper(strings.TrimSpace(s))] = true
		}
		opts.StationFilter = func(id string) bool { return allow[strings.ToUpper(id)] }
	}
	genRes := impedance.GeneratePhoenixProfilesDat(parsed, opts)
	if genRes.Text == "" || len(genRes.Used) == 0 {
		return nil, fmt.Errorf("%w: не удалось получить спектры импеданса (пропущено станций: %d; %s)", ErrPermanent, len(genRes.Skipped), firstNotes(genRes.Notes))
	}
	now := time.Now().UTC()
	res := &Result{
		TaskID: msg.TaskID, Status: impstore.StatusDone, InputName: name,
		ProfilesDat: genRes.Text, Warnings: parsed.Warnings, Notes: genRes.Notes,
		Used: genRes.Used, CreatedAt: now, CompletedAt: now,
	}
	for _, u := range parsed.Unrecognized {
		res.Unrecognized = append(res.Unrecognized, UnrecognizedInfo{Name: u.Name, Reason: u.Reason})
	}
	for _, s := range genRes.Skipped {
		res.Skipped = append(res.Skipped, impstore.SkippedInfo{ID: s.ID, Reason: s.Reason})
	}
	res.Header = ProfilesHeader{
		PeriodsCount: len(genRes.Periods), Stations: append([]string(nil), genRes.Used...),
		Rows: strings.Count(genRes.Text, "\n"), Bytes: len(genRes.Text), Scale: p.scale(),
	}
	res.Header.Rows = 0
	for _, l := range strings.Split(genRes.Text, "\n") {
		if l != "" && !strings.HasPrefix(l, "#") && !strings.HasPrefix(l, ">") {
			res.Header.Rows++
		}
	}
	res.Stations = stationsFromAligned(genRes.Stations, p.scale())
	return res, nil
}

func firstNotes(notes []string) string {
	if len(notes) == 0 {
		return "нет диагностики"
	}
	if len(notes) > 3 {
		notes = notes[:3]
	}
	return strings.Join(notes, "; ")
}

func stationsFromAligned(stations []impedance.Station, scale float64) []StationResult {
	out := make([]StationResult, 0, len(stations))
	for _, st := range stations {
		sr := StationResult{Code: st.Code, Lat: st.Lat, Lon: st.Lon, X: st.X, Y: st.Y, Z: st.Z}
		sr.Periods = append([]float64(nil), st.Period...)
		n := len(st.Period)
		sr.Zxx = make([]ComplexJSON, n)
		sr.Zxy = make([]ComplexJSON, n)
		sr.Zyx = make([]ComplexJSON, n)
		sr.Zyy = make([]ComplexJSON, n)
		pick := func(arr []impedance.Complex, i int) impedance.Complex {
			if i < len(arr) {
				return arr[i]
			}
			return impedance.Complex{}
		}
		for i := 0; i < n; i++ {
			sr.Zxx[i] = ComplexJSON{Re: pick(st.Zxx, i).Re * scale, Im: pick(st.Zxx, i).Im * scale}
			sr.Zxy[i] = ComplexJSON{Re: pick(st.Zxy, i).Re * scale, Im: pick(st.Zxy, i).Im * scale}
			sr.Zyx[i] = ComplexJSON{Re: pick(st.Zyx, i).Re * scale, Im: pick(st.Zyx, i).Im * scale}
			sr.Zyy[i] = ComplexJSON{Re: pick(st.Zyy, i).Re * scale, Im: pick(st.Zyy, i).Im * scale}
		}
		for i := 0; i < n; i++ {
			if i < len(st.Coh) && st.Coh[i] != nil {
				sr.Coh = append(sr.Coh, st.Coh[i])
			}
		}
		for i := 0; i < n; i++ {
			if i < len(st.Error) && st.Error[i] != nil {
				m := map[string]float64{}
				for k, v := range st.Error[i] {
					m[k] = v * scale
				}
				sr.Error = append(sr.Error, m)
			}
		}
		out = append(out, sr)
	}
	return out
}

// saveResult сохраняет результат и переводит задачу в done.
func (p *Processor) saveResult(ctx context.Context, msg Message, res *Result, start time.Time, dur time.Duration) error {
	res.CreatedAt = start.UTC()
	res.CompletedAt = time.Now().UTC()
	res.DurationSec = dur.Seconds()
	data, err := json.Marshal(res)
	if err != nil {
		return fmt.Errorf("сериализация результата: %w", err)
	}
	key, err := p.Store.SaveResult(ctx, msg.TaskID, data)
	if err != nil {
		return fmt.Errorf("запись результата: %w", err)
	}
	_, err = p.Store.Update(ctx, msg.TaskID, func(t *impstore.Task) error {
		t.Status = impstore.StatusDone
		t.ResultKey = key
		t.Error = ""
		t.PermanentErr = false
		now := time.Now().UTC()
		t.CompletedAt = &now
		used := append([]string(nil), res.Used...)
		t.ResultSummary = &impstore.Summary{
			Stations: len(res.Used), Periods: res.Header.PeriodsCount, Rows: res.Header.Rows,
			Bytes: res.Header.Bytes, Used: used, Skipped: append([]impstore.SkippedInfo(nil), res.Skipped...),
			Warnings: len(res.Warnings),
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("обновление статуса: %w", err)
	}
	return nil
}

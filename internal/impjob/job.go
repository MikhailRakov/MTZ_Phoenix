// Package impjob — преобразование входа Phoenix в Profiles.dat: загрузка сырых
// данных → распознавание архива Phoenix → спектры импеданса → Profiles.dat.
package impjob

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mtz_phoenix/internal/impedance"
	"mtz_phoenix/internal/phoenix"

	"github.com/sirupsen/logrus"
)

// Ошибки обработки.
var (
	// ErrPermanent — постоянная ошибка (данные/формат/параметры): повтор не поможет.
	ErrPermanent = errors.New("impjob: permanent error")
	// ErrTransient — временная ошибка (сеть/диск/S3): повтор может помочь.
	ErrTransient = errors.New("impjob: transient error")
)

// Параметры обработки по умолчанию.
const DefaultImpedanceScale = impedance.IMPEDANCE_TO_AP3DMT

// Params — параметры обработки.
type Params struct {
	SegmentLength int      `json:"segment_length,omitempty"`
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

// SkippedInfo — станция, пропущенная при обработке.
type SkippedInfo struct {
	ID     string `json:"id"`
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

// Result — результат преобразования входа Phoenix в Profiles.dat.
type Result struct {
	TaskID       string             `json:"task_id"`
	Status       string             `json:"status"`
	InputName    string             `json:"input_name,omitempty"`
	Stations     []StationResult    `json:"stations"`
	ProfilesDat  string             `json:"profiles_dat"`
	Header       ProfilesHeader     `json:"header"`
	Warnings     []string           `json:"warnings,omitempty"`
	Notes        []string           `json:"notes,omitempty"`
	Used         []string           `json:"used_stations,omitempty"`
	Skipped      []SkippedInfo      `json:"skipped_stations,omitempty"`
	Unrecognized []UnrecognizedInfo `json:"unrecognized,omitempty"`
	CreatedAt    time.Time          `json:"created_at"`
	CompletedAt  time.Time          `json:"completed_at"`
	DurationSec  float64            `json:"duration_sec"`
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
	if info.Size() > maxInputSize {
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

// Processor — исполнитель преобразования Phoenix → Profiles.dat.
type Processor struct {
	Source InputSource
	Logger *logrus.Logger
	Now    func() time.Time
	Scale  float64
}

// NewProcessor — конструктор с дефолтами.
func NewProcessor(logger *logrus.Logger) *Processor {
	return &Processor{Source: LocalInputSource{}, Logger: logger, Now: time.Now}
}

func (p *Processor) scale() float64 {
	if p.Scale > 0 {
		return p.Scale
	}
	return DefaultImpedanceScale
}

// Convert выполняет преобразование входа Phoenix в Profiles.dat (Result) без
// очереди и без сохранения задачи в хранилище. Используется автономным
// консьюмером (cmd/consumer).
func (p *Processor) Convert(ctx context.Context, inputPath string, params Params) (*Result, error) {
	if err := params.Validate(); err != nil {
		return nil, err
	}
	return p.execute(ctx, inputPath, params)
}

// execute — сам расчёт: загрузка → архивы → Profiles.dat.
func (p *Processor) execute(ctx context.Context, inputPath string, params Params) (*Result, error) {
	src := p.Source
	if src == nil {
		src = LocalInputSource{}
	}
	name, data, err := src.Load(ctx, inputPath)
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
			WindowSize: params.WindowSizeEff(),
			Overlap:    params.Overlap,
			Rotation:   params.Rotation,
		},
		ImpedanceScale: p.scale(),
		Header:         params.Header,
	}
	if len(params.CoordinateOverrides) > 0 {
		overrides := make(map[string]impedance.CoordOverride, len(params.CoordinateOverrides))
		for id, co := range params.CoordinateOverrides {
			overrides[strings.ToUpper(strings.TrimSpace(id))] = co
		}
		opts.CoordinateOverrides = overrides
	}
	if len(params.Stations) > 0 {
		allow := map[string]bool{}
		for _, s := range params.Stations {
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
		TaskID: "convert", Status: "done", InputName: name,
		ProfilesDat: genRes.Text, Warnings: parsed.Warnings, Notes: genRes.Notes,
		Used: genRes.Used, CreatedAt: now, CompletedAt: now,
	}
	for _, u := range parsed.Unrecognized {
		res.Unrecognized = append(res.Unrecognized, UnrecognizedInfo{Name: u.Name, Reason: u.Reason})
	}
	for _, s := range genRes.Skipped {
		res.Skipped = append(res.Skipped, SkippedInfo{ID: s.ID, Reason: s.Reason})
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

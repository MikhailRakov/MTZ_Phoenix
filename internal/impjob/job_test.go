package impjob

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mtz_phoenix/internal/impedance"

	"github.com/sirupsen/logrus"
)

func testLogger() *logrus.Logger {
	l := logrus.New()
	l.SetOutput(io.Discard)
	return l
}

// realD7 — путь к реальным данным Phoenix (пропуск, если рядом нет MTZ_S).
func realD7(t *testing.T) string {
	t.Helper()
	root := filepath.Join("..", "..", "..", "MTZ_S", "MT_data_C_flash", "d", "d7")
	if _, err := os.Stat(root); err != nil {
		t.Skipf("реальные данные Phoenix недоступны: %v", err)
	}
	return root
}

func newTestProcessor(t *testing.T) *Processor {
	t.Helper()
	p := NewProcessor(testLogger())
	p.Scale = DefaultImpedanceScale
	return p
}

func ptr(v float64) *float64 { return &v }

func TestParamsValidate(t *testing.T) {
	bad := []Params{
		{Rotation: 400},
		{SegmentLength: 100}, // не степень двойки
		{SegmentLength: 8},   // < 16
		{Overlap: ptr(-0.1)},
		{Overlap: ptr(0.99)},
	}
	for i, p := range bad {
		if err := p.Validate(); err == nil || !errors.Is(err, ErrPermanent) {
			t.Errorf("bad[%d]: ожидалась ErrPermanent, получено %v", i, err)
		}
	}
	ok := []Params{
		{},
		{SegmentLength: 4096},
		{SegmentLength: 16, Rotation: -360, Overlap: ptr(0)},
		{SegmentLength: 8192, Overlap: ptr(0.95)},
	}
	for i, p := range ok {
		if err := p.Validate(); err != nil {
			t.Errorf("ok[%d]: неожиданная ошибка %v", i, err)
		}
	}
}

// TestConvertSuccessWithArchive — успешный путь: локальный вход (каталог d7) →
// обработка → Profiles.dat и станции в результате.
func TestConvertSuccessWithArchive(t *testing.T) {
	d7 := realD7(t)
	p := newTestProcessor(t)
	res, err := p.Convert(context.Background(), d7, Params{})
	if err != nil {
		t.Fatalf("Convert: %v", err)
	}
	if res.ProfilesDat == "" || len(res.Used) != 3 {
		t.Fatalf("результат: used=%v, profiles len=%d", res.Used, len(res.ProfilesDat))
	}
	if len(res.Stations) != 3 || len(res.Stations[0].Periods) == 0 {
		t.Fatalf("станции результата: %+v", res.Stations)
	}
	if res.Header.Stations == nil || res.Header.Rows == 0 {
		t.Fatalf("шапка: %+v", res.Header)
	}
}

// TestConvertStationFilter — фильтр станций из параметров.
func TestConvertStationFilter(t *testing.T) {
	d7 := realD7(t)
	p := newTestProcessor(t)
	res, err := p.Convert(context.Background(), d7, Params{Stations: []string{"1332813b"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Used) != 1 || res.Used[0] != "1332813B" {
		t.Fatalf("использованные станции: %v", res.Used)
	}
}

// TestConvertCoordinateOverrides — правка координат из формы доезжает до
// результата: lat/lon станции в Profiles.dat и в StationResult заменяются.
func TestConvertCoordinateOverrides(t *testing.T) {
	d7 := realD7(t)
	p := newTestProcessor(t)
	lat, lon := 55.5, 37.25
	res, err := p.Convert(context.Background(), d7, Params{
		Stations:            []string{"1332813A"},
		CoordinateOverrides: map[string]impedance.CoordOverride{"1332813a": {Latitude: &lat, Longitude: &lon}},
	})
	if err != nil {
		t.Fatalf("Convert: %v", err)
	}
	if len(res.Stations) != 1 {
		t.Fatalf("станции: %+v", res.Stations)
	}
	st := res.Stations[0]
	if st.Lat != lat || st.Lon != lon {
		t.Fatalf("координаты станции не применены: lat=%v lon=%v", st.Lat, st.Lon)
	}
	if !strings.Contains(res.ProfilesDat, "55.5000") {
		t.Fatalf("в Profiles.dat нет исправленной широты")
	}
}

// TestCoordinateOverridesValidation — диапазон координат проверяется до расчёта.
func TestCoordinateOverridesValidation(t *testing.T) {
	bad := Params{CoordinateOverrides: map[string]impedance.CoordOverride{"A": {Latitude: ptr(91)}}}
	if err := bad.Validate(); err == nil || !errors.Is(err, ErrPermanent) {
		t.Fatalf("ожидалась ErrPermanent: %v", err)
	}
	bad = Params{CoordinateOverrides: map[string]impedance.CoordOverride{"A": {Longitude: ptr(-181)}}}
	if err := bad.Validate(); err == nil || !errors.Is(err, ErrPermanent) {
		t.Fatalf("ожидалась ErrPermanent для долготы: %v", err)
	}
}

// TestConvertPermanentError — несуществующий формат/битые данные: ErrPermanent.
func TestConvertPermanentError(t *testing.T) {
	p := newTestProcessor(t)
	bad := filepath.Join(t.TempDir(), "bad.zip")
	if err := os.WriteFile(bad, []byte("это не архив"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Convert(context.Background(), bad, Params{}); err == nil || !errors.Is(err, ErrPermanent) {
		t.Fatalf("ожидалась ErrPermanent, получено %v", err)
	}
}

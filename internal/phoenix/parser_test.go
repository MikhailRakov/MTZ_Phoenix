package phoenix

import (
	"os"
	"path/filepath"
	"testing"
)

// testDataDir — каталог с реальными данными Phoenix (MTZ_S/mt_time_data).
func testDataDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join("..", "..", "..", "MTZ_S", "mt_time_data")
	if _, err := os.Stat(dir); err != nil {
		t.Skipf("нет тестовых данных: %v", err)
	}
	return dir
}

func readTestFile(t *testing.T, parts ...string) []byte {
	t.Helper()
	path := filepath.Join(append([]string{testDataDir(t)}, parts...)...)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestParseTblRealFile(t *testing.T) {
	res := ParseTbl(readTestFile(t, "DATA", "1369712A.TBL"))
	if len(res.Records) != 118 {
		t.Fatalf("records=%d, want 118", len(res.Records))
	}
	if res.Tags["FILE"] != "1369712A" || res.Tags["SRVY"] != "PrisayanoEn" || res.Tags["CMPY"] != "EMGEO" {
		t.Fatalf("tags: %v %v %v", res.Tags["FILE"], res.Tags["SRVY"], res.Tags["CMPY"])
	}
	if res.Tags["HW"] != "MTU2E" || res.Tags["VER"] != "3100E6" {
		t.Fatalf("hw/ver: %v %v", res.Tags["HW"], res.Tags["VER"])
	}
	info := ExtractStationInfo(res)
	if info.FileName != "1369712A" || info.Survey != "PrisayanoEn" || info.Company != "EMGEO" {
		t.Fatalf("info: %+v", info)
	}
	if info.Instrument != "MTU2E" || info.Firmware != "3100E6" {
		t.Fatalf("instrument: %q firmware: %q", info.Instrument, info.Firmware)
	}
	if info.Lat == nil || *info.Lat < -90 || *info.Lat > 90 {
		t.Fatalf("lat: %v", info.Lat)
	}
	if info.Lon == nil || *info.Lon < -180 || *info.Lon > 180 {
		t.Fatalf("lon: %v", info.Lon)
	}
	if info.HxSensor == "" || info.HySensor == "" || info.HzSensor == "" {
		t.Fatalf("sensors: %q %q %q", info.HxSensor, info.HySensor, info.HzSensor)
	}
	if info.StartTime == "" {
		t.Fatal("startTime пуст")
	}
}

func TestParseTblEmptyAndStartup(t *testing.T) {
	res := ParseTbl(nil)
	if res == nil || len(res.Records) != 0 || len(res.Tags) != 0 {
		t.Fatalf("empty tbl: %+v", res)
	}
	info := ExtractStationInfo(res)
	if info.FileName != "" || info.Survey != "" {
		t.Fatalf("info: %+v", info)
	}
	startup := ParseTbl(readTestFile(t, "DATA", "Startup.tbl"))
	if len(startup.Records) == 0 {
		t.Fatal("Startup.tbl: нет записей")
	}
}

func TestParseDmsCoordinate(t *testing.T) {
	lat, ok := ParseDmsCoordinate("5617.176,N")
	if !ok || !(lat > 56.28626 && lat < 56.28628) {
		t.Fatalf("lat=%v ok=%v", lat, ok)
	}
	lon, ok := ParseDmsCoordinate("09916.954,E")
	if !ok || !(lon > 99.28256 && lon < 99.28258) {
		t.Fatalf("lon=%v ok=%v", lon, ok)
	}
	if v, ok := ParseDmsCoordinate("3345.5,S"); !ok || v >= 0 {
		t.Fatalf("S: %v %v", v, ok)
	}
	if v, ok := ParseDmsCoordinate("11820.3,W"); !ok || v >= 0 {
		t.Fatalf("W: %v %v", v, ok)
	}
	for _, bad := range []string{"invalid", "", "12.5,N"} {
		if v, ok := ParseDmsCoordinate(bad); ok {
			t.Fatalf("%q: got %v", bad, v)
		}
	}
}

func TestParseCalFileReal(t *testing.T) {
	cal, err := ParseCalFile(readTestFile(t, "Cal", "COIL2430.CLC"))
	if err != nil {
		t.Fatal(err)
	}
	if len(cal.Rows) == 0 || (cal.RowSize != 32 && cal.RowSize != 56 && cal.RowSize != 128) {
		t.Fatalf("rows=%d rowSize=%d", len(cal.Rows), cal.RowSize)
	}
	curves := CalResponseCurves(cal)
	if len(curves) != len(cal.Rows) {
		t.Fatalf("curves=%d rows=%d", len(curves), len(cal.Rows))
	}
	if len(curves) > 0 {
		if curves[0].FreqHz <= 0 {
			t.Fatalf("freqHz=%v", curves[0].FreqHz)
		}
		if curves[0].FreqHz <= curves[len(curves)-1].FreqHz {
			t.Fatal("кривые должны идти по убыванию частоты")
		}
		if curves[0].Amp <= curves[len(curves)-1].Amp {
			t.Fatal("амплитуда должна убывать к низкой частоте")
		}
	}
	clb, err := ParseCalFile(readTestFile(t, "Cal", "1482.CLB"))
	if err != nil {
		t.Fatal(err)
	}
	if len(clb.Rows) == 0 || clb.RowSize != 128 {
		t.Fatalf("CLB: rows=%d rowSize=%d", len(clb.Rows), clb.RowSize)
	}
	// 56-байтовые строки (12 значений) — файлы 1339.CLB/1369.CLB из реальных съёмок;
	// раньше парсер их отвергал («Не удалось определить структуру таблицы»).
	clb56, err := ParseCalFile(readTestFile(t, "Cal", "1339.CLB"))
	if err != nil {
		t.Fatalf("1339.CLB: %v", err)
	}
	if clb56.RowSize != 56 || len(clb56.Rows) != 72 {
		t.Fatalf("1339.CLB: rows=%d rowSize=%d, want 72/56", len(clb56.Rows), clb56.RowSize)
	}
	if len(clb56.Rows[0].Values) != 12 {
		t.Fatalf("1339.CLB: values/row=%d, want 12", len(clb56.Rows[0].Values))
	}
	if len(CalResponseCurves(clb56)) == 0 {
		t.Fatal("1339.CLB: нет кривых")
	}
	if _, err := ParseCalFile(make([]byte, 200)); err == nil || err != ErrCalStructure {
		t.Fatalf("invalid: err=%v", err)
	}
	if _, err := ParseCalFile(make([]byte, 10)); err == nil || err != ErrCalTooShort {
		t.Fatalf("short: err=%v", err)
	}
}

func TestCalResponseCurvesByType(t *testing.T) {
	cal, err := ParseCalFile(readTestFile(t, "Cal", "COIL2430.CLC"))
	if err != nil {
		t.Fatal(err)
	}
	byType := CalResponseCurvesByType(cal)
	if len(byType) == 0 {
		t.Fatal("нет кривых")
	}
	for i := 1; i < len(byType); i++ {
		if byType[i].Type < byType[i-1].Type {
			t.Fatal("типы не отсортированы")
		}
	}
	for _, c := range byType {
		for i := 1; i < len(c.Points); i++ {
			if c.Points[i].FreqHz < c.Points[i-1].FreqHz {
				t.Fatal("точки не отсортированы по частоте")
			}
		}
	}
}

func TestMatchCalFiles(t *testing.T) {
	names := []string{"COIL2429.CLC", "COIL2430.CLC", "CHZ.CLE", "NONE.CLC", "1339.CLB"}
	info := &StationInfo{RawTags: map[string]any{"HXSN": "COIL2429", "HYSN": "COIL2430", "HZSN": "CHZ"}}
	m := MatchCalFiles(names, info)
	if len(m.Hx) != 1 || m.Hx[0] != "COIL2429.CLC" {
		t.Fatalf("Hx: %v", m.Hx)
	}
	if len(m.Hy) != 1 || m.Hy[0] != "COIL2430.CLC" {
		t.Fatalf("Hy: %v", m.Hy)
	}
	if len(m.Hz) != 1 || m.Hz[0] != "CHZ.CLE" {
		t.Fatalf("Hz: %v", m.Hz)
	}
	if len(m.Unmatched) != 2 {
		t.Fatalf("unmatched: %v", m.Unmatched)
	}
	m2 := MatchCalFiles([]string{"UNKNOWN.CLC"}, info)
	if len(m2.Hx) != 0 || len(m2.Unmatched) != 1 || m2.Unmatched[0] != "UNKNOWN.CLC" {
		t.Fatalf("m2: %+v", m2)
	}
	m3 := MatchCalFiles([]string{"COIL2429.CLC"}, &StationInfo{})
	if len(m3.Hx) != 0 || len(m3.Unmatched) != 1 {
		t.Fatalf("m3: %+v", m3)
	}
	m4 := MatchCalFiles([]string{"A.CLC"}, nil)
	if len(m4.Unmatched) != 1 || m4.Unmatched[0] != "A.CLC" {
		t.Fatalf("m4: %+v", m4)
	}
	m5 := MatchCalFiles([]string{"coil2429.clc", "CHZ.cLe"}, &StationInfo{RawTags: map[string]any{"HXSN": "COIL2429", "HZSN": "CHZ"}})
	if len(m5.Hx) != 1 || m5.Hx[0] != "coil2429.clc" || len(m5.Hz) != 1 || m5.Hz[0] != "CHZ.cLe" {
		t.Fatalf("m5: %+v", m5)
	}
}

func TestBuildStationListAndMapView(t *testing.T) {
	lat1, lon1 := 56.0, 99.0
	lat2, lon2 := 56.5, 99.4
	infos := []StationInfo{
		{FileName: "S1", Lat: &lat1, Lon: &lon1, ElevationRaw: 100},
		{FileName: "S1", Lat: &lat2, Lon: &lon2}, // дубль
		{FileName: "", Lat: &lat2, Lon: &lon2},   // id из fallback
	}
	list := BuildStationList(infos, []string{"", "", "FALLBACK.TBL"})
	if len(list) != 2 {
		t.Fatalf("list=%+v", list)
	}
	if list[0].StationID != "S1" || list[1].StationID != "FALLBACK" {
		t.Fatalf("ids: %v %v", list[0].StationID, list[1].StationID)
	}
	mv := MapViewForStations(list)
	if mv == nil || mv.Zoom != 6 {
		t.Fatalf("mv=%+v", mv)
	}
	if MapViewForStations(nil) != nil {
		t.Fatal("nil ожидался")
	}
}

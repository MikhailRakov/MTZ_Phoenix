// Package phoenix — парсер полевых файлов Phoenix Geophysics (V5-2000 / MTU-5A):
// .TBL (конфигурация станции/записи), калибровочные файлы Cal/* (.CLC/.CLB/.CLE)
// и семантический слой (координаты DMS, список станций, сопоставление датчиков).
//
// Порт MTZ_S/front/js/import/phoenix/phoenixParser.js (1:1 по формату байтов).
package phoenix

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// ---------------------------------------------------------------------------
// .TBL — конфигурация записи
// ---------------------------------------------------------------------------

// Типы значений в записи TBL (байт [11]).
const (
	TblTypeU32      = 0x00
	TblTypeF64      = 0x01
	TblTypeStr4     = 0x02
	TblTypeStr13    = 0x04
	TblTypeDatetime = 0x05
)

// RecordSize — размер одной записи TBL.
const RecordSize = 25

var tagRE = regexp.MustCompile(`^[A-Z0-9]{2,4}$`)

// TblDatetime — значение даты/времени Phoenix.
type TblDatetime struct {
	ISO     string // "" если дата невалидна
	Valid   bool
	Parts   [8]byte
	Century byte
}

// TblRecord — одна запись TBL.
type TblRecord struct {
	Tag    string
	Type   byte
	Value  any // float64, uint32, int32, string или TblDatetime
	Header [8]byte
}

// TblResult — результат разбора .TBL.
type TblResult struct {
	Records []TblRecord
	Tags    map[string]any // тег→значение; при дублях побеждает последнее
}

// DecodePhoenixDatetime разбирает 8-байтовое значение даты/времени Phoenix:
// [0]=флаг, [1]=сек, [2]=мин, [3]=час, [4]=месяц, [5]=год, [6]=день, [7]=век (0x14=20xx).
func DecodePhoenixDatetime(b []byte) TblDatetime {
	var dt TblDatetime
	copy(dt.Parts[:], b[:8])
	_, sec, min, hour, month, year, day, century := dt.Parts[0], dt.Parts[1], dt.Parts[2], dt.Parts[3], dt.Parts[4], dt.Parts[5], dt.Parts[6], dt.Parts[7]
	dt.Century = century
	if month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || min > 59 || sec > 59 {
		return dt
	}
	var base int
	if century == 0x14 {
		base = 2000
	} else {
		base = int(century) * 100
	}
	fullYear := base + int(year)
	dt.ISO = fmt.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d", fullYear, month, day, hour, min, sec)
	dt.Valid = true
	return dt
}

func isASCIIAlpha(b byte) bool {
	return (b >= 0x41 && b <= 0x5a) || (b >= 0x61 && b <= 0x7a)
}

// decodeStrOrI32 — тип 0x02: ASCII-строка до \0 (в пределах 13 байт), если среди
// байтов есть латинские буквы и нет непечатных; иначе int32 LE.
func decodeStrOrI32(bytes []byte, off int) any {
	hasAlpha := false
	strLen := 0
	for i := 0; i < 13; i++ {
		b := bytes[off+i]
		if b == 0 {
			break
		}
		strLen = i + 1
		if isASCIIAlpha(b) {
			hasAlpha = true
		} else if b < 0x20 || b > 0x7e {
			return int32(binary.LittleEndian.Uint32(bytes[off:]))
		}
	}
	if !hasAlpha || strLen == 0 {
		return int32(binary.LittleEndian.Uint32(bytes[off:]))
	}
	return string(bytes[off : off+strLen])
}

// ParseTbl разбирает .TBL-файл Phoenix.
func ParseTbl(bytes []byte) *TblResult {
	res := &TblResult{Tags: make(map[string]any)}
	for off := 0; off+RecordSize <= len(bytes); off += RecordSize {
		tagRaw := bytes[off : off+4]
		tag := strings.TrimRight(string(tagRaw), "\x00")
		if !tagRE.MatchString(tag) {
			break // маркер конца файла (0x03 00 00 00 ...)
		}
		tp := bytes[off+11]
		vOff := off + 12
		var value any
		switch tp {
		case TblTypeF64:
			value = math.Float64frombits(binary.LittleEndian.Uint64(bytes[vOff:]))
		case TblTypeStr4:
			value = decodeStrOrI32(bytes, vOff)
		case TblTypeStr13:
			slice := bytes[vOff : vOff+13]
			end := len(slice)
			for i, b := range slice {
				if b == 0 {
					end = i
					break
				}
			}
			value = string(slice[:end])
		case TblTypeDatetime:
			value = DecodePhoenixDatetime(bytes[vOff : vOff+8])
		case TblTypeU32:
			value = binary.LittleEndian.Uint32(bytes[vOff:])
		default:
			value = binary.LittleEndian.Uint32(bytes[vOff:])
		}
		rec := TblRecord{Tag: tag, Type: tp, Value: value}
		copy(rec.Header[:], bytes[off+4:off+12])
		res.Records = append(res.Records, rec)
		res.Tags[tag] = value
	}
	return res
}

// ---------------------------------------------------------------------------
// Семантический слой TBL
// ---------------------------------------------------------------------------

var dmsRE = regexp.MustCompile(`^(\d{3,})(\.\d+)?,?\s*([NSEWnsew])$`)

// ParseDmsCoordinate — «5617.176,N» / «09916.954,E» → десятичные градусы.
// Формат [d]ddmm.mmm,H: все цифры до точки = градусы+минуты слитно,
// последние 2 цифры перед точкой — целая часть минут.
func ParseDmsCoordinate(s string) (float64, bool) {
	m := dmsRE.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return 0, false
	}
	intPart := m[1]
	if len(intPart) < 3 {
		return 0, false
	}
	deg, err := strconv.Atoi(intPart[:len(intPart)-2])
	if err != nil {
		return 0, false
	}
	minutes, err := strconv.ParseFloat(intPart[len(intPart)-2:]+m[2], 64)
	if err != nil || math.IsNaN(minutes) || math.IsInf(minutes, 0) || minutes < 0 || minutes >= 60 {
		return 0, false
	}
	dec := float64(deg) + minutes/60
	hemi := strings.ToUpper(m[3])
	if hemi == "S" || hemi == "W" {
		dec = -dec
	}
	if math.IsNaN(dec) || math.IsInf(dec, 0) {
		return 0, false
	}
	return dec, true
}

func tagNum(tags map[string]any, key string, fallback float64) float64 {
	v, ok := tags[key]
	if !ok {
		return fallback
	}
	switch x := v.(type) {
	case float64:
		if !math.IsNaN(x) && !math.IsInf(x, 0) {
			return x
		}
	case uint32:
		return float64(x)
	case int32:
		return float64(x)
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f
		}
	}
	return fallback
}

func tagStr(tags map[string]any, key string) string {
	if v, ok := tags[key].(string); ok {
		return v
	}
	return ""
}

func tagDT(tags map[string]any, key string) string {
	if v, ok := tags[key].(TblDatetime); ok && v.ISO != "" {
		return v.ISO
	}
	return ""
}

// StationInfo — параметры станции/записи из разобранного TBL.
type StationInfo struct {
	// Идентификация
	FileName   string
	Survey     string
	Company    string
	Site       string
	Instrument string
	Firmware   string
	// Координаты и рельеф
	LatRaw       string
	LonRaw       string
	Lat          *float64
	Lon          *float64
	ElevationRaw float64
	ExLine       float64
	EyLine       float64
	EAzimuth     float64
	HAzimuth     float64
	Declination  float64
	HxSensor     string
	HySensor     string
	HzSensor     string
	NRef         float64
	FSCV         float64
	TSTV         float64
	HAtt         float64
	HNom         float64
	CCMin        float64
	CCMax        float64
	LineFreq     float64
	StartTime    string
	EndTime      string
	GPSSync      string
	FileTime     string
	NTPFix       string
	Battery1     float64
	Battery2     float64
	Battery3     float64
	Temperature  float64
	NSatellites  float64
	Mode         float64
	RawTags      map[string]any
}

// ExtractStationInfo извлекает параметры станции/записи из разобранного TBL.
func ExtractStationInfo(tbl *TblResult) StationInfo {
	t := tbl.Tags
	if t == nil {
		t = map[string]any{}
	}
	info := StationInfo{
		FileName:     tagStr(t, "FILE"),
		Survey:       tagStr(t, "SRVY"),
		Company:      tagStr(t, "CMPY"),
		Site:         tagStr(t, "SITE"),
		Instrument:   tagStr(t, "HW"),
		Firmware:     tagStr(t, "VER"),
		LatRaw:       tagStr(t, "LATG"),
		LonRaw:       tagStr(t, "LNGG"),
		ElevationRaw: tagNum(t, "ELEV", 0),
		ExLine:       tagNum(t, "EXLN", 0),
		EyLine:       tagNum(t, "EYLN", 0),
		EAzimuth:     tagNum(t, "EAZM", 0),
		HAzimuth:     tagNum(t, "HAZM", 0),
		Declination:  tagNum(t, "DECL", 0),
		HxSensor:     tagStr(t, "HXSN"),
		HySensor:     tagStr(t, "HYSN"),
		HzSensor:     tagStr(t, "HZSN"),
		NRef:         tagNum(t, "NREF", 0),
		FSCV:         tagNum(t, "FSCV", 0),
		TSTV:         tagNum(t, "TSTV", 0),
		HAtt:         tagNum(t, "HATT", 0),
		HNom:         tagNum(t, "HNOM", 0),
		CCMin:        tagNum(t, "CCMN", 0),
		CCMax:        tagNum(t, "CCMX", 0),
		LineFreq:     tagNum(t, "LFRQ", 0),
		StartTime:    tagDT(t, "STIM"),
		EndTime:      tagDT(t, "ETIM"),
		GPSSync:      tagDT(t, "TSYN"),
		FileTime:     tagDT(t, "FTIM"),
		NTPFix:       tagDT(t, "NUTC"),
		Battery1:     tagNum(t, "BAT1", 0),
		Battery2:     tagNum(t, "BAT2", 0),
		Battery3:     tagNum(t, "BAT3", 0),
		Temperature:  tagNum(t, "TEMP", 0),
		NSatellites:  tagNum(t, "NSAT", 0),
		Mode:         tagNum(t, "MODE", 0),
		RawTags:      t,
	}
	if info.Instrument == "" {
		info.Instrument = info.Firmware
	}
	if lat, ok := ParseDmsCoordinate(info.LatRaw); ok {
		info.Lat = &lat
	}
	if lon, ok := ParseDmsCoordinate(info.LonRaw); ok {
		info.Lon = &lon
	}
	return info
}

// ---------------------------------------------------------------------------
// Список станций и параметры вида карты
// ---------------------------------------------------------------------------

// StationListItem — нормализованная запись списка станций.
type StationListItem struct {
	StationID   string
	Latitude    *float64
	Longitude   *float64
	Elevation   *float64
	Declination *float64
	Instrument  *string
}

func strPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func delExt(name string) string {
	if i := strings.LastIndex(name, "."); i > 0 {
		return name[:i]
	}
	return name
}

// BuildStationList нормализует список станций из результатов ExtractStationInfo.
// stationId берётся из fileName (тег FILE), при пустом — из fallbackNames[i].
// Записи без id и без координат отбрасываются; дубликаты по stationId — первая побеждает.
func BuildStationList(infos []StationInfo, fallbackNames []string) []StationListItem {
	out := []StationListItem{}
	seen := map[string]bool{}
	for i, info := range infos {
		id := strings.TrimSpace(info.FileName)
		if id == "" && i < len(fallbackNames) {
			id = strings.TrimSpace(delExt(fallbackNames[i]))
		}
		var lat, lon *float64
		if info.Lat != nil {
			lat = info.Lat
		}
		if info.Lon != nil {
			lon = info.Lon
		}
		if id == "" && lat == nil && lon == nil {
			continue
		}
		if id != "" && seen[id] {
			continue
		}
		if id != "" {
			seen[id] = true
		}
		item := StationListItem{
			StationID:   id,
			Latitude:    lat,
			Longitude:   lon,
			Elevation:   &[]float64{info.ElevationRaw}[0],
			Declination: &[]float64{info.Declination}[0],
			Instrument:  strPtr(info.Instrument),
		}
		if item.StationID == "" {
			item.StationID = fmt.Sprintf("№%d", len(out)+1)
		}
		out = append(out, item)
	}
	return out
}

// MapView — параметры вида карты для набора станций.
type MapView struct {
	Center [2]float64
	Zoom   int
}

// MapViewForStations вычисляет центр и zoom для набора станций.
// 1 станция → центр на ней, zoom 8. Несколько → центр bbox, zoom по максимальному разбросу:
// ≥5°→4, ≥2°→5, ≥0.5°→6, ≥0.1°→7, иначе 8. Станции без координат игнорируются.
//
// Deprecated: географическая карта заменена физической схемой (stationPlot.js).
func MapViewForStations(stations []StationListItem) *MapView {
	var pts [][2]float64
	for _, s := range stations {
		if s.Latitude == nil || s.Longitude == nil {
			continue
		}
		lat, lon := *s.Latitude, *s.Longitude
		if math.Abs(lat) <= 90 && math.Abs(lon) <= 180 {
			pts = append(pts, [2]float64{lat, lon})
		}
	}
	if len(pts) == 0 {
		return nil
	}
	if len(pts) == 1 {
		return &MapView{Center: pts[0], Zoom: 8}
	}
	minLat, maxLat := pts[0][0], pts[0][0]
	minLon, maxLon := pts[0][1], pts[0][1]
	for _, p := range pts[1:] {
		minLat = math.Min(minLat, p[0])
		maxLat = math.Max(maxLat, p[0])
		minLon = math.Min(minLon, p[1])
		maxLon = math.Max(maxLon, p[1])
	}
	spread := math.Max(maxLat-minLat, maxLon-minLon)
	zoom := 8
	switch {
	case spread >= 5:
		zoom = 4
	case spread >= 2:
		zoom = 5
	case spread >= 0.5:
		zoom = 6
	case spread >= 0.1:
		zoom = 7
	}
	return &MapView{Center: [2]float64{(minLat + maxLat) / 2, (minLon + maxLon) / 2}, Zoom: zoom}
}

// ---------------------------------------------------------------------------
// Калибровочные файлы .CLC / .CLB / .CLE
// ---------------------------------------------------------------------------

const calHeaderSize = 132

// detectCalRowSize определяет размер строки таблицы калибровки (.CLC/.CLB/.CLE).
//
// Формат строки: [type u8][pad u8 x2][flag u8][periodUs u32 LE][float32 values...],
// то есть stride = 8 байт заголовка + N*4 байт значений. В реальных данных
// встречаются stride 32 (8 значений), 56 (12 значений — файлы 1339.CLB/1369.CLB)
// и 128 (30 значений). Тип строки ∈ {2,3,4,5}; поля flag и pad у разных
// генераторов заполнены произвольно, поэтому единственный надёжный признак
// границы строки — байт типа. Ищем минимальный stride (кратный 8), при котором
// тело файла делится нацело и каждая строка имеет тип 2..5 (не менее 4 строк).
func detectCalRowSize(bytes []byte) int {
	body := len(bytes) - calHeaderSize
	if body < 32 {
		return 0
	}
	for rowSize := 8; rowSize <= 512; rowSize += 8 {
		if body%rowSize != 0 {
			continue
		}
		nrows := body / rowSize
		if nrows < 4 {
			continue
		}
		valid := true
		for i := 0; i < nrows; i++ {
			t := bytes[calHeaderSize+i*rowSize]
			if t < 2 || t > 5 {
				valid = false
				break
			}
		}
		if valid {
			return rowSize
		}
	}
	return 0
}

// CalRow — одна строка таблицы калибровки.
type CalRow struct {
	Type     byte
	Flag     byte
	PeriodUs uint32
	FreqHz   float64
	Values   []float32
}

// CalFile — разобранный файл калибровки.
type CalFile struct {
	Model    string
	Firmware string
	Serial   string
	RowSize  int
	Rows     []CalRow
}

func calReadStr(bytes []byte, off, length int) string {
	slice := bytes[off : off+length]
	end := len(slice)
	for i, b := range slice {
		if b == 0 {
			end = i
			break
		}
	}
	return strings.TrimSpace(string(slice[:end]))
}

// ErrCalTooShort — файл калибровки короче заголовка.
var ErrCalTooShort = errors.New("Файл калибровки слишком короткий")

// ErrCalStructure — не удалось определить структуру таблицы.
var ErrCalStructure = errors.New("Не удалось определить структуру таблицы калибровки")

// ParseCalFile разбирает файл калибровки Phoenix (.CLC/.CLB/.CLE).
func ParseCalFile(bytes []byte) (*CalFile, error) {
	if len(bytes) < calHeaderSize+8 {
		return nil, ErrCalTooShort
	}
	cal := &CalFile{
		Model:    calReadStr(bytes, 20, 12),
		Firmware: calReadStr(bytes, 32, 12),
		Serial:   calReadStr(bytes, 64, 13),
	}
	rowSize := detectCalRowSize(bytes)
	if rowSize == 0 {
		return nil, ErrCalStructure
	}
	cal.RowSize = rowSize
	floatsPerRow := (rowSize - 8) / 4
	for off := calHeaderSize; off+rowSize <= len(bytes); off += rowSize {
		periodUs := binary.LittleEndian.Uint32(bytes[off+4:])
		values := make([]float32, floatsPerRow)
		for i := 0; i < floatsPerRow; i++ {
			values[i] = math.Float32frombits(binary.LittleEndian.Uint32(bytes[off+8+i*4:]))
		}
		row := CalRow{
			Type:     bytes[off],
			Flag:     bytes[off+3],
			PeriodUs: periodUs,
			Values:   values,
		}
		if periodUs > 0 {
			row.FreqHz = 1e6 / float64(periodUs)
		}
		cal.Rows = append(cal.Rows, row)
	}
	return cal, nil
}

// CalPoint — точка кривой отклика датчика.
type CalPoint struct {
	FreqHz   float64
	PeriodUs uint32
	Amp      float32
	Phase    float32
	Re       float32
	Im       float32
	Groups   [][]float32
}

// CalResponseCurves — кривые отклика датчика для визуализации: частота + амплитуда/фаза.
// Для строк из 6 float32: [4]=амплитуда, [5]=фаза (рад), [0..1] — Re/Im.
// Для строк из 30 float32 (5 групп) берётся первая группа; остальные в groups.
func CalResponseCurves(cal *CalFile) []CalPoint {
	out := make([]CalPoint, 0, len(cal.Rows))
	for _, r := range cal.Rows {
		groups := make([][]float32, 0)
		for g := 0; g+6 <= len(r.Values); g += 6 {
			groups = append(groups, append([]float32(nil), r.Values[g:g+6]...))
		}
		first := r.Values
		if len(groups) > 0 {
			first = groups[0]
		}
		pt := CalPoint{FreqHz: r.FreqHz, PeriodUs: r.PeriodUs, Groups: groups}
		if len(first) >= 6 {
			pt.Re = first[0]
			pt.Im = first[1]
			pt.Amp = first[4]
			pt.Phase = first[5]
		} else {
			for i, v := range first {
				switch i {
				case 0:
					pt.Re = v
				case 1:
					pt.Im = v
				case 4:
					pt.Amp = v
				case 5:
					pt.Phase = v
				}
			}
		}
		out = append(out, pt)
	}
	return out
}

// CalTypeCurve — кривая отклика одного типа строк.
type CalTypeCurve struct {
	Type   int
	Points []CalPoint
}

// CalResponseCurvesByType разбиение файла калибровки на отдельные кривые отклика по типу строки.
func CalResponseCurvesByType(cal *CalFile) []CalTypeCurve {
	if cal == nil {
		return nil
	}
	byType := map[int][]CalPoint{}
	types := []int{}
	for _, r := range cal.Rows {
		groups := make([][]float32, 0)
		for g := 0; g+6 <= len(r.Values); g += 6 {
			groups = append(groups, append([]float32(nil), r.Values[g:g+6]...))
		}
		first := r.Values
		if len(groups) > 0 {
			first = groups[0]
		}
		pt := CalPoint{FreqHz: r.FreqHz, PeriodUs: r.PeriodUs, Groups: groups}
		if len(first) >= 6 {
			pt.Re, pt.Im, pt.Amp, pt.Phase = first[0], first[1], first[4], first[5]
		}
		tp := int(r.Type)
		if _, ok := byType[tp]; !ok {
			types = append(types, tp)
		}
		byType[tp] = append(byType[tp], pt)
	}
	sort.Ints(types)
	out := make([]CalTypeCurve, 0, len(types))
	for _, tp := range types {
		pts := byType[tp]
		sort.SliceStable(pts, func(i, j int) bool { return pts[i].FreqHz < pts[j].FreqHz })
		out = append(out, CalTypeCurve{Type: tp, Points: pts})
	}
	return out
}

// ---------------------------------------------------------------------------
// Сопоставление датчиков станции и калибровочных файлов
// ---------------------------------------------------------------------------

// MatchCalResult — карта канал→имена файлов-кандидатов.
type MatchCalResult struct {
	Hx        []string
	Hy        []string
	Hz        []string
	Unmatched []string
}

var calExtRE = regexp.MustCompile(`(?i)\.(CLC|CLB|CLE)$`)

// MatchCalFiles по серийным номерам датчиков из TBL (HXSN/HYSN/HZSN) сопоставляет
// файлы из Cal/: имя файла = серийный номер (COIL2430.CLC) либо содержимое
// заголовка cal.serial (CHZ.CLE → serial "CHZ").
func MatchCalFiles(calFileNames []string, stationInfo *StationInfo) MatchCalResult {
	rawTags := map[string]any{}
	if stationInfo != nil && stationInfo.RawTags != nil {
		rawTags = stationInfo.RawTags
	}
	hx := strings.ToUpper(tagStr(rawTags, "HXSN"))
	hy := strings.ToUpper(tagStr(rawTags, "HYSN"))
	hz := strings.ToUpper(tagStr(rawTags, "HZSN"))
	result := MatchCalResult{Hx: []string{}, Hy: []string{}, Hz: []string{}, Unmatched: []string{}}
	used := map[string]bool{}
	wanted := []struct {
		ch     string
		serial string
		dst    *[]string
	}{
		{"Hx", hx, &result.Hx},
		{"Hy", hy, &result.Hy},
		{"Hz", hz, &result.Hz},
	}
	for _, w := range wanted {
		if len(w.serial) < 2 {
			continue
		}
		for _, name := range calFileNames {
			base := strings.ToUpper(calExtRE.ReplaceAllString(name, ""))
			if base == w.serial || strings.HasPrefix(w.serial, base) {
				*w.dst = append(*w.dst, name)
				used[name] = true
			}
		}
	}
	for _, n := range calFileNames {
		if !used[n] {
			result.Unmatched = append(result.Unmatched, n)
		}
	}
	return result
}

package impedance

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"mtz_phoenix/internal/phoenix"
)

// ===========================================================================
// Порт MTZ_S/front/js/import/phoenix/phoenixArchive.js:
//   распознанный архив Phoenix → spectra → Profiles.dat (AP3DMT)
// ===========================================================================

// StandardPeriods — стандартная MT-сетка периодов (с): 10^-4 … 10^3.8, 0.2 декады.
// Точно как STANDARD_PERIODS в JS (из-за накопления шага 0.2 цикл доходит до 3.8, 40 точек).
var StandardPeriods = func() []float64 {
	out := make([]float64, 0, 40)
	for d := -4.0; d <= 4.0; d += 0.2 {
		out = append(out, toPrecision(math.Pow(10, d), 6))
	}
	return out
}()

// toPrecision — приближение Number.prototype.toPrecision(sig) для конечного числа.
func toPrecision(v float64, sig int) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v == 0 {
		return v
	}
	s := strconv.FormatFloat(v, 'g', sig, 64)
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return v
	}
	return f
}

// dedupFracKey — ключ дедупликации частот (JS: f.toPrecision(8)).
func dedupFracKey(f float64) string {
	return strconv.FormatFloat(f, 'g', 8, 64)
}

// ---------------------------------------------------------------------------
// Структуры разобранного архива
// ---------------------------------------------------------------------------

// CalEntry — калибровочный файл станции.
type CalEntry struct {
	Name   string
	Parsed *phoenix.CalFile
}

// ArchiveStream — поток .TSn станции.
type ArchiveStream struct {
	Name   string
	Ext    string
	FsHint float64
	Parsed *LegacyResult
	Error  string
}

// ArchiveStation — станция, собранная из файлов архива.
type ArchiveStation struct {
	ID            string
	Snum          string
	HasTbl        bool
	TblName       string
	Info          *phoenix.StationInfo
	Tags          map[string]any
	Streams       []ArchiveStream
	StreamsFailed []ArchiveStream
	Cals          []CalEntry
}

// UnrecognizedEntry — нераспознанный файл архива.
type UnrecognizedEntry struct {
	Name   string
	Reason string
}

// ParsedArchive — результат распознавания архива Phoenix.
type ParsedArchive struct {
	Stations     []ArchiveStation
	Unrecognized []UnrecognizedEntry
	Warnings     []string
}

var stationKeyRE = regexp.MustCompile(`(?i)^0?(\d{7})([A-Z])\.[A-Z0-9]+$`)

// stationKeyFrom — '1332813A.TS4' → {id:'1332813A', snum:'1332813'}; Startup.tbl → nil.
func stationKeyFrom(base string) (id, snum string, ok bool) {
	m := stationKeyRE.FindStringSubmatch(phoenix.BaseName(base))
	if m == nil {
		return "", "", false
	}
	return strings.ToUpper(m[1] + m[2]), m[1], true
}

var tsExtRE = regexp.MustCompile(`^\.ts[2345]$`)

// ParsePhoenixArchive распознаёт и разбирает заголовки файлов архива (без DSP).
func ParsePhoenixArchive(entries []phoenix.ArchiveEntry) *ParsedArchive {
	res := &ParsedArchive{Stations: []ArchiveStation{}, Unrecognized: []UnrecognizedEntry{}, Warnings: []string{}}
	type acc struct {
		key      string
		snum     string
		tblName  string
		tblBytes []byte
		streams  []ArchiveStream
		cals     []CalEntry
	}
	byStation := map[string]*acc{}
	order := []string{}
	ensure := func(id, snum string) *acc {
		if a, ok := byStation[id]; ok {
			return a
		}
		a := &acc{key: id, snum: snum}
		byStation[id] = a
		order = append(order, id)
		return a
	}

	for _, e := range entries {
		base := phoenix.BaseName(e.Name)
		if base == "" || !phoenix.IsKnownPhoenixFile(base) || len(e.Bytes) == 0 {
			if base != "" {
				res.Unrecognized = append(res.Unrecognized, UnrecognizedEntry{Name: e.Name, Reason: "нераспознанный файл или пустая запись"})
			}
			continue
		}
		id, snum, ok := stationKeyFrom(base)
		ext := phoenix.ExtOf(base)
		if !ok {
			reason := "имя без идентификатора станции"
			if ext == ".tbl" {
				reason = "конфигурация регистратора, не станция"
			}
			res.Unrecognized = append(res.Unrecognized, UnrecognizedEntry{Name: e.Name, Reason: reason})
			continue
		}
		st := ensure(id, snum)
		switch {
		case ext == ".tbl":
			if st.tblBytes != nil {
				res.Warnings = append(res.Warnings, fmt.Sprintf("повторный .TBL для %s: %s", id, e.Name))
			} else {
				st.tblName = e.Name
				st.tblBytes = e.Bytes
			}
		case tsExtRE.MatchString(ext):
			rec := ArchiveStream{Name: e.Name, Ext: ext, FsHint: phoenix.FsByExt[ext]}
			parsed, err := ParseLegacyTsn(e.Bytes)
			if err != nil {
				rec.Error = err.Error()
				res.Warnings = append(res.Warnings, fmt.Sprintf("%s: разбор потока не удался (%s)", base, rec.Error))
			} else {
				rec.Parsed = parsed
				if len(parsed.Blocks) > 0 && parsed.Blocks[0].Fs != rec.FsHint {
					res.Warnings = append(res.Warnings, fmt.Sprintf("%s: Fs=%v в заголовке не равен ожидаемому для %s (%v)", base, parsed.Blocks[0].Fs, ext, rec.FsHint))
				}
			}
			st.streams = append(st.streams, rec)
		default: // .clc/.clb/.cle
			ce := CalEntry{Name: e.Name}
			if cal, err := phoenix.ParseCalFile(e.Bytes); err == nil {
				ce.Parsed = cal
			}
			st.cals = append(st.cals, ce)
		}
	}

	for _, id := range order {
		a := byStation[id]
		st := ArchiveStation{ID: a.key, Snum: a.snum, HasTbl: a.tblBytes != nil, TblName: "", Tags: map[string]any{}}
		if a.tblBytes != nil {
			st.TblName = a.tblName
			tbl := phoenix.ParseTbl(a.tblBytes)
			info := phoenix.ExtractStationInfo(tbl)
			st.Info = &info
			st.Tags = tbl.Tags
		} else {
			res.Warnings = append(res.Warnings, fmt.Sprintf("%s: нет .TBL — только потоки, калибровка counts недоступна", id))
		}
		for _, s := range a.streams {
			if s.Parsed != nil {
				st.Streams = append(st.Streams, s)
			} else {
				st.StreamsFailed = append(st.StreamsFailed, s)
			}
		}
		st.Cals = a.cals
		res.Stations = append(res.Stations, st)
	}
	sort.SliceStable(res.Stations, func(i, j int) bool { return res.Stations[i].ID < res.Stations[j].ID })
	return res
}

// ---------------------------------------------------------------------------
// Единицы каналов
// ---------------------------------------------------------------------------

// LegacyChannelScaleFor — множитель counts→физ. единица с учётом EYLN для ey
// (LegacyChannelScale берёт EXLN для обоих E-каналов).
func LegacyChannelScaleFor(tags map[string]any, channel string) *ChannelScale {
	if channel != "ey" {
		return LegacyChannelScale(tags, channel)
	}
	eg := LegacyChannelScale(tags, "ey")
	if eg == nil {
		return nil
	}
	fscv, okF := tagFloat(tags, "FSCV")
	egain, okEG := tagFloat(tags, "EGN")
	if !okEG {
		egain = 1e6
	}
	eyln, okE := tagFloat(tags, "EYLN")
	if !okF || math.IsNaN(fscv) || math.IsInf(fscv, 0) || math.IsNaN(egain) || math.IsInf(egain, 0) || egain == 0 || !okE || eyln == 0 {
		return eg
	}
	base := fscv / math.Pow(2, 23) * 1000
	return &ChannelScale{Unit: "mV/km", Factor: base / egain / eyln * 1000}
}

// ChannelData — канал потока в физических единицах (или counts).
type ChannelData struct {
	Data   []float64
	Unit   string
	Scaled bool
}

// StreamToPhysicalUnits — склеивает блоки потока по порядку и переводит в физ. единицы.
func StreamToPhysicalUnits(parsed *LegacyResult, tags map[string]any) (map[string]ChannelData, error) {
	if parsed == nil || len(parsed.Blocks) == 0 {
		return nil, fmt.Errorf("поток не разобран: нет блоков")
	}
	blocks := parsed.Blocks
	names := blocks[0].ChannelOrder
	if len(names) == 0 {
		names = []string{"ex", "ey", "hx", "hy", "hz"}
	}
	out := make(map[string]ChannelData, len(names))
	for _, name := range names {
		total := 0
		for _, b := range blocks {
			total += len(b.Channels[name])
		}
		sc := LegacyChannelScaleFor(tags, name)
		data := make([]float64, 0, total)
		for _, b := range blocks {
			counts := b.Channels[name]
			if len(counts) == 0 {
				continue
			}
			if sc != nil {
				for _, v := range counts {
					data = append(data, v*sc.Factor)
				}
			} else {
				data = append(data, counts...)
			}
		}
		cd := ChannelData{Data: data, Unit: "counts"}
		if sc != nil {
			cd.Unit = sc.Unit
			cd.Scaled = true
		}
		out[name] = cd
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Спектры станции
// ---------------------------------------------------------------------------

// SpectraOpts — опции построения спектров станции.
type SpectraOpts struct {
	Periods    []float64 // базовая сетка периодов; nil → StandardPeriods
	WindowSize int
	Overlap    *float64 // nil → 0.5 (как в JS)
	Rotation   float64
}

// StationSpectra — результат buildStationSpectra.
type StationSpectra struct {
	Rows      []ImpedanceEstimate
	Notes     []string
	PerStream []PerStreamInfo
}

// PerStreamInfo — диагностика по одному потоку.
type PerStreamInfo struct {
	Name string
	Fs   float64
	N    int
	Rows int
}

func overlapOrDefault(ov *float64) float64 {
	if ov == nil {
		return 0.5
	}
	return *ov
}

// BuildStationSpectra — спектры станции: каждый пригодный поток даёт строки на сетке
// периодов (по умолчанию StandardPeriods ∩ полоса потока f∈[0.002fs, 0.4fs]);
// перекрытие разрешается в пользу потока с бо́льшим Fs. Значения — в конвенции
// exp(+iωt) в единицах E/H-каналов (mV/km / nT).
func BuildStationSpectra(station ArchiveStation, opts SpectraOpts) StationSpectra {
	res := StationSpectra{Notes: []string{}}
	base := opts.Periods
	if base == nil {
		base = StandardPeriods
	}
	streams := append([]ArchiveStream(nil), station.Streams...)
	sort.SliceStable(streams, func(i, j int) bool {
		fi, fj := 0.0, 0.0
		if streams[i].Parsed != nil && len(streams[i].Parsed.Blocks) > 0 {
			fi = streams[i].Parsed.Blocks[0].Fs
		}
		if streams[j].Parsed != nil && len(streams[j].Parsed.Blocks) > 0 {
			fj = streams[j].Parsed.Blocks[0].Fs
		}
		return fi > fj
	})
	byFreq := map[string]ImpedanceEstimate{}
	for _, s := range streams {
		if s.Parsed == nil || len(s.Parsed.Blocks) == 0 {
			continue
		}
		phys, err := StreamToPhysicalUnits(s.Parsed, station.Tags)
		if err != nil {
			res.Notes = append(res.Notes, fmt.Sprintf("%s: %s", phoenix.BaseName(s.Name), err.Error()))
			continue
		}
		need := []string{"ex", "ey", "hx", "hy"}
		var missing []string
		for _, k := range need {
			if _, ok := phys[k]; !ok {
				missing = append(missing, k)
			}
		}
		if len(missing) > 0 {
			res.Notes = append(res.Notes, fmt.Sprintf("%s: нет каналов %s", phoenix.BaseName(s.Name), strings.Join(missing, ",")))
			continue
		}
		allScaled := true
		for _, k := range need {
			if !phys[k].Scaled {
				allScaled = false
			}
		}
		if !allScaled && station.HasTbl {
			res.Notes = append(res.Notes, fmt.Sprintf("%s: часть E/H-масштабов не определена из TBL — значения в counts", phoenix.BaseName(s.Name)))
		}
		fs := s.Parsed.Blocks[0].Fs
		if math.IsNaN(fs) || math.IsInf(fs, 0) || fs <= 0 {
			res.Notes = append(res.Notes, fmt.Sprintf("%s: нет Fs в блоках", phoenix.BaseName(s.Name)))
			continue
		}
		grid := make([]float64, 0, len(base))
		for _, p := range base {
			if math.IsNaN(p) || math.IsInf(p, 0) || p <= 0 {
				continue
			}
			f := 1 / p
			if f >= 0.002*fs && f <= 0.4*fs {
				grid = append(grid, f)
			}
		}
		if len(grid) == 0 {
			res.Notes = append(res.Notes, fmt.Sprintf("%s: сетка частот вне полосы (Fs=%v)", phoenix.BaseName(s.Name), fs))
			continue
		}
		ov := overlapOrDefault(opts.Overlap)
		spectra, err := EstimateImpedanceSpectra(EstimateParams{
			Ex: phys["ex"].Data, Ey: phys["ey"].Data,
			Hx: phys["hx"].Data, Hy: phys["hy"].Data,
			Fs: fs, Frequencies: grid,
			WindowSize: opts.WindowSize, Overlap: ov, Rotation: opts.Rotation,
		})
		if err != nil {
			res.Notes = append(res.Notes, fmt.Sprintf("%s: DSP сбой (%s)", phoenix.BaseName(s.Name), err.Error()))
			continue
		}
		res.PerStream = append(res.PerStream, PerStreamInfo{Name: s.Name, Fs: fs, N: len(phys["ex"].Data), Rows: len(spectra)})
		seenThisStream := map[string]bool{}
		for _, row := range spectra {
			if row.Degenerate {
				continue
			}
			key := dedupFracKey(row.Freq)
			if _, exists := byFreq[key]; exists {
				continue // более высокочастотный поток уже выиграл
			}
			if seenThisStream[key] {
				continue // бины сетки схлопнулись в один FFT-бин — первый ближе к запросу
			}
			seenThisStream[key] = true
			byFreq[key] = row
		}
	}
	rows := make([]ImpedanceEstimate, 0, len(byFreq))
	for _, r := range byFreq {
		rows = append(rows, r)
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].Period > rows[j].Period })
	if len(rows) == 0 {
		res.Notes = append(res.Notes, "спектры не получены ни из одного потока")
	}
	res.Rows = rows
	return res
}

// ---------------------------------------------------------------------------
// Profiles.dat
// ---------------------------------------------------------------------------

// CoordOverride — правки координат станции из формы.
type CoordOverride struct {
	Latitude    *float64 `json:"latitude,omitempty"`
	Longitude   *float64 `json:"longitude,omitempty"`
	Elevation   *float64 `json:"elevation,omitempty"`
	Declination *float64 `json:"declination,omitempty"`
}

// Origin — точка плоской проекции lat/lon → x/y.
type Origin struct {
	Lat float64
	Lon float64
}

// GenerateOpts — опции полной генерации Profiles.dat из архива.
type GenerateOpts struct {
	StationFilter       func(id string) bool
	CoordinateOverrides map[string]CoordOverride
	Spectra             SpectraOpts
	Origin              *Origin
	ImpedanceScale      float64 // 0 → IMPEDANCE_TO_AP3DMT
	Header              string
}

// SkippedStation — станция, пропущенная при генерации.
type SkippedStation struct {
	ID     string
	Reason string
}

// ProfilesResult — результат генерации Profiles.dat.
type ProfilesResult struct {
	Text     string
	Used     []string
	Skipped  []SkippedStation
	Notes    []string
	Periods  []float64 // общая сетка периодов (alignToPeriods)
	Stations []Station // станции с тензорами в конвенции AP3DMT (масштаб не применён)
}

func projectToLocal(lat, lon float64, origin Origin) (x, y float64) {
	const toRad = math.Pi / 180
	x = (lon - origin.Lon) * 111320 * math.Cos(origin.Lat*toRad)
	y = (lat - origin.Lat) * 110540
	return x, y
}

func ptrVal(p *float64) (float64, bool) {
	if p == nil {
		return 0, false
	}
	return *p, true
}

// GeneratePhoenixProfilesDat — полный выход «распознанный архив → текст Profiles.dat».
func GeneratePhoenixProfilesDat(parsed *ParsedArchive, opts GenerateOpts) ProfilesResult {
	res := ProfilesResult{Used: []string{}, Skipped: []SkippedStation{}, Notes: []string{}}
	if parsed == nil {
		return res
	}
	type withCoord struct {
		st        ArchiveStation
		lat, lon  float64
		elev, dec float64
	}
	wc := make([]withCoord, 0)
	for _, st := range parsed.Stations {
		if opts.StationFilter != nil && !opts.StationFilter(st.ID) {
			continue
		}
		co := opts.CoordinateOverrides[st.ID]
		var lat, lon, elev, dec float64
		var haveLat, haveLon, haveElev, haveDec bool
		if v, ok := ptrVal(co.Latitude); ok {
			lat, haveLat = v, true
		}
		if v, ok := ptrVal(co.Longitude); ok {
			lon, haveLon = v, true
		}
		if v, ok := ptrVal(co.Elevation); ok {
			elev, haveElev = v, true
		}
		if v, ok := ptrVal(co.Declination); ok {
			dec, haveDec = v, true
		}
		if st.Info != nil {
			if !haveLat {
				if v, ok := ptrVal(st.Info.Lat); ok {
					lat, haveLat = v, true
				}
			}
			if !haveLon {
				if v, ok := ptrVal(st.Info.Lon); ok {
					lon, haveLon = v, true
				}
			}
			if !haveElev {
				elev, haveElev = st.Info.ElevationRaw, true
			}
			if !haveDec {
				dec, haveDec = st.Info.Declination, true
			}
		}
		if !haveLat || !haveLon {
			res.Skipped = append(res.Skipped, SkippedStation{ID: st.ID, Reason: "нет координат (проверьте TBL или заполните форму)"})
			continue
		}
		wc = append(wc, withCoord{st: st, lat: lat, lon: lon, elev: elev, dec: dec})
	}
	if len(wc) == 0 {
		return res
	}
	origin := Origin{Lat: wc[0].lat, Lon: wc[0].lon}
	if opts.Origin != nil {
		origin = *opts.Origin
	}
	type built struct {
		station Station
		rows    []ImpedanceEstimate
	}
	builtList := make([]built, 0)
	for _, w := range wc {
		sp := BuildStationSpectra(w.st, opts.Spectra)
		for _, n := range sp.Notes {
			res.Notes = append(res.Notes, fmt.Sprintf("%s: %s", w.st.ID, n))
		}
		if len(sp.Rows) == 0 {
			res.Skipped = append(res.Skipped, SkippedStation{ID: w.st.ID, Reason: "нет спектров (см. warnings)"})
			continue
		}
		x, y := projectToLocal(w.lat, w.lon, origin)
		periods := make([]float64, 0, len(sp.Rows))
		zxx := make([]Complex, 0, len(sp.Rows))
		zxy := make([]Complex, 0, len(sp.Rows))
		zyx := make([]Complex, 0, len(sp.Rows))
		zyy := make([]Complex, 0, len(sp.Rows))
		coh := make([]map[string]float64, 0, len(sp.Rows))
		errs := make([]map[string]float64, 0, len(sp.Rows))
		for _, r := range sp.Rows {
			periods = append(periods, r.Period)
			zxx = append(zxx, ImpedanceToAp3dmt(r.Zxx))
			zxy = append(zxy, ImpedanceToAp3dmt(r.Zxy))
			zyx = append(zyx, ImpedanceToAp3dmt(r.Zyx))
			zyy = append(zyy, ImpedanceToAp3dmt(r.Zyy))
			ch := map[string]float64{}
			if v, ok := r.Coherence["zxy"]; ok {
				ch["zxy"] = v
			}
			coh = append(coh, ch)
			em := map[string]float64{}
			for k, v := range r.Error {
				em[k] = v
			}
			errs = append(errs, em)
		}
		_ = periods
		builtList = append(builtList, built{
			station: Station{
				Code: w.st.ID, Lat: w.lat, Lon: w.lon, X: x, Y: y, Z: w.elev,
				Period: periods, Zxx: zxx, Zxy: zxy, Zyx: zyx, Zyy: zyy,
				Error: errs, Coh: coh,
			},
			rows: sp.Rows,
		})
	}
	if len(builtList) == 0 {
		return res
	}
	// станция-«донор» — с максимумом строк
	sort.SliceStable(builtList, func(i, j int) bool {
		return len(builtList[i].station.Period) > len(builtList[j].station.Period)
	})
	master := append([]float64(nil), builtList[0].station.Period...)
	alignedStations := make([]Station, 0, len(builtList))
	for _, b := range builtList {
		a := alignToPeriods(b.station, master)
		alignedStations = append(alignedStations, a)
		res.Used = append(res.Used, a.Code)
	}
	scale := opts.ImpedanceScale
	if scale == 0 {
		scale = IMPEDANCE_TO_AP3DMT
	}
	res.Text = BuildPhoenixProfilesDat(alignedStations, master, ProfilesOpts{ImpedanceScale: scale, Header: opts.Header})
	res.Periods = master
	res.Stations = alignedStations
	return res
}

func interpComplex(rows []struct {
	period float64
	value  Complex
}, targetPeriod float64) Complex {
	nan := Complex{math.NaN(), math.NaN()}
	if len(rows) == 0 {
		return nan
	}
	lp := math.Log10(targetPeriod)
	lo, hi := -1, -1
	for i, r := range rows {
		if r.period <= targetPeriod && (lo < 0 || r.period > rows[lo].period) {
			lo = i
		}
		if r.period >= targetPeriod && (hi < 0 || r.period < rows[hi].period) {
			hi = i
		}
	}
	ai := lo
	if ai < 0 {
		ai = hi
	}
	bi := hi
	if bi < 0 {
		bi = lo
	}
	if ai < 0 {
		return nan
	}
	a := rows[ai].value
	if bi < 0 || bi == ai {
		return a
	}
	b := rows[bi].value
	la := math.Log10(rows[lo].period)
	lb := math.Log10(rows[hi].period)
	t := 0.0
	if la != lb {
		t = (lp - la) / (lb - la)
	}
	return Complex{a.Re + (b.Re-a.Re)*t, a.Im + (b.Im-a.Im)*t}
}

func interpScalar(rows []struct {
	period float64
	value  float64
}, targetPeriod float64) float64 {
	nan := math.NaN()
	if len(rows) == 0 {
		return nan
	}
	lp := math.Log10(targetPeriod)
	lo, hi := -1, -1
	for i, r := range rows {
		if math.IsNaN(r.value) || math.IsInf(r.value, 0) {
			continue
		}
		if r.period <= targetPeriod && (lo < 0 || r.period > rows[lo].period) {
			lo = i
		}
		if r.period >= targetPeriod && (hi < 0 || r.period < rows[hi].period) {
			hi = i
		}
	}
	if lo < 0 && hi < 0 {
		return nan
	}
	if lo < 0 {
		return rows[hi].value
	}
	if hi < 0 {
		return rows[lo].value
	}
	if lo == hi {
		return rows[lo].value
	}
	la := math.Log10(rows[lo].period)
	lb := math.Log10(rows[hi].period)
	t := 0.0
	if la != lb {
		t = (lp - la) / (lb - la)
	}
	return rows[lo].value + (rows[hi].value-rows[lo].value)*t
}

func alignToPeriods(station Station, masterPeriods []float64) Station {
	if len(station.Period) == len(masterPeriods) {
		eq := true
		for i, p := range station.Period {
			if p != masterPeriods[i] {
				eq = false
				break
			}
		}
		if eq {
			return station
		}
	}
	type cplxRow = struct {
		period float64
		value  Complex
	}
	type scalRow = struct {
		period float64
		value  float64
	}
	mk := func(arr []Complex) []cplxRow {
		out := make([]cplxRow, 0, len(station.Period))
		for i, p := range station.Period {
			var v Complex
			if i < len(arr) {
				v = arr[i]
			}
			out = append(out, cplxRow{period: p, value: v})
		}
		return out
	}
	rowsZxx, rowsZxy, rowsZyx, rowsZyy := mk(station.Zxx), mk(station.Zxy), mk(station.Zyx), mk(station.Zyy)
	cohRows := make([]scalRow, 0, len(station.Period))
	for i, p := range station.Period {
		v := math.NaN()
		if i < len(station.Coh) && station.Coh[i] != nil {
			v = station.Coh[i]["zxy"]
		}
		cohRows = append(cohRows, scalRow{period: p, value: v})
	}
	errRows := make([]scalRow, 0, len(station.Period))
	for i, p := range station.Period {
		v := math.NaN()
		if i < len(station.Error) && station.Error[i] != nil {
			v = station.Error[i]["zxy"]
		}
		errRows = append(errRows, scalRow{period: p, value: v})
	}
	_ = errRows
	interpErr := func(comp string) []float64 {
		rr := make([]scalRow, 0, len(station.Period))
		for i, p := range station.Period {
			v := math.NaN()
			if i < len(station.Error) && station.Error[i] != nil {
				if e, ok := station.Error[i][comp]; ok {
					v = e
				}
			}
			rr = append(rr, scalRow{period: p, value: v})
		}
		out := make([]float64, 0, len(masterPeriods))
		for _, p := range masterPeriods {
			out = append(out, interpScalar(rr, p))
		}
		return out
	}
	eZxx, eZxy, eZyx, eZyy := interpErr("zxx"), interpErr("zxy"), interpErr("zyx"), interpErr("zyy")
	al := Station{
		Code: station.Code, Lat: station.Lat, Lon: station.Lon,
		X: station.X, Y: station.Y, Z: station.Z,
		Period: append([]float64(nil), masterPeriods...),
		Zxx:    make([]Complex, len(masterPeriods)),
		Zxy:    make([]Complex, len(masterPeriods)),
		Zyx:    make([]Complex, len(masterPeriods)),
		Zyy:    make([]Complex, len(masterPeriods)),
		Coh:    make([]map[string]float64, len(masterPeriods)),
		Error:  make([]map[string]float64, len(masterPeriods)),
	}
	for i, p := range masterPeriods {
		al.Zxx[i] = interpComplex(rowsZxx, p)
		al.Zxy[i] = interpComplex(rowsZxy, p)
		al.Zyx[i] = interpComplex(rowsZyx, p)
		al.Zyy[i] = interpComplex(rowsZyy, p)
		al.Coh[i] = map[string]float64{"zxy": interpScalar(cohRows, p)}
		al.Error[i] = map[string]float64{"zxx": eZxx[i], "zxy": eZxy[i], "zyx": eZyx[i], "zyy": eZyy[i]}
	}
	return al
}

package impedance

import (
	"fmt"
	"math"
	"strings"
)

// ===========================================================================
// Конвенции и выгрузка
// ===========================================================================

// ImpedanceRow — значения тензора станции на одном периоде (в единицах AP3DMT).
type ImpedanceRow struct {
	Zxx   Complex            `json:"zxx"`
	Zxy   Complex            `json:"zxy"`
	Zyx   Complex            `json:"zyx"`
	Zyy   Complex            `json:"zyy"`
	Error map[string]float64 `json:"error,omitempty"`
	Coh   map[string]float64 `json:"coherence,omitempty"`
}

// Station — станция для Profiles.dat: значения уже в единицах AP3DMT
// ([V/m]/[T], конвенция exp(-i*w*t)) либо масштабируются через impedancScale.
type Station struct {
	Code   string
	Lat    float64
	Lon    float64
	X      float64
	Y      float64
	Z      float64
	Period []float64 // опционально: периоды строк (если не заданы — используются общие periods)
	Zxx    []Complex
	Zxy    []Complex
	Zyx    []Complex
	Zyy    []Complex
	Error  []map[string]float64
	Coh    []map[string]float64
}

var compsOrder = []string{"zxx", "zxy", "zyx", "zyy"}

func exp6(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		v = 0
	}
	s := fmt.Sprintf("%.6E", v)
	// Python-подобный вид: 1.000000E+01 — уже так; нормализуем экспоненту до 2 цифр
	i := strings.IndexByte(s, 'E')
	if i < 0 {
		return s
	}
	mant := s[:i]
	sign := ""
	expPart := s[i+1:]
	if strings.HasPrefix(expPart, "+") || strings.HasPrefix(expPart, "-") {
		sign = expPart[:1]
		expPart = expPart[1:]
	}
	for len(expPart) < 2 {
		expPart = "0" + expPart
	}
	return mant + "E" + sign + expPart
}

func padStart(s string, w int) string {
	if len(s) >= w {
		return s
	}
	return strings.Repeat(" ", w-len(s)) + s
}

func padEnd(s string, w int) string {
	if len(s) >= w {
		return s
	}
	return s + strings.Repeat(" ", w-len(s))
}

// FormatRow — строка данных фиксированной ширины (как в эталонном Profiles.dat).
func FormatRow(period float64, code string, lat, lon, X, Y, Z float64, comp string, real, imag, err float64) string {
	return exp6(period) + " " +
		padEnd(code, 7) + " " +
		padStart(fmt.Sprintf("%.7f", lat), 12) + " " +
		padStart(fmt.Sprintf("%.7f", lon), 12) + " " +
		padStart(fmt.Sprintf("%.3f", X), 12) + " " +
		padStart(fmt.Sprintf("%.3f", Y), 12) + " " +
		padStart(fmt.Sprintf("%.3f", Z), 12) + " " +
		comp + " " +
		padStart(exp6(real), 15) + " " +
		padStart(exp6(imag), 15) + " " +
		padStart(exp6(err), 15)
}

// ProfilesOpts — опции генерации Profiles.dat.
type ProfilesOpts struct {
	ImpedanceScale float64
	Header         string
}

// BuildPhoenixProfilesDat — текст Profiles.dat (секция Full_Impedance) по станциям Phoenix.
// stations[i].Zxx/Zxy/Zyx/Zyy — срезы по индексу периода. periods — общая сетка периодов.
func BuildPhoenixProfilesDat(stations []Station, periods []float64, opts ProfilesOpts) string {
	scale := opts.ImpedanceScale
	if scale == 0 {
		scale = 1
	}
	headerText := opts.Header
	if headerText == "" {
		headerText = "Phoenix MT data processed in MTZ_Phoenix"
	}

	var sb strings.Builder
	sb.WriteString("#  " + headerText + "\n")
	sb.WriteString("#  Period(s) Code GG_Lat GG_Lon X(m) Y(m) Z(m) Component Real Imag Error\n")
	sb.WriteString(">  Full_Impedance\n")
	sb.WriteString(">  exp(-i\\omega t)\n")
	sb.WriteString(">  [V/m]/[T]\n")
	sb.WriteString(">   0.000\n")
	sb.WriteString(">     0.0000000    0.0000000    0.000\n")
	sb.WriteString(fmt.Sprintf(">  %d %d\n", len(periods), len(stations)))

	for k, period := range periods {
		for _, st := range stations {
			var errRow, cohRow map[string]float64
			if k < len(st.Error) {
				errRow = st.Error[k]
			}
			if k < len(st.Coh) {
				cohRow = st.Coh[k]
			}
			_ = cohRow
			for _, c := range compsOrder {
				v, ok := stationComp(st, c, k)
				if !ok {
					continue
				}
				err := 0.0
				if errRow != nil {
					if e, ok := errRow[c]; ok {
						err = e
					} else if e, ok := errRow["zxx"]; ok {
						err = e
					}
				}
				amp := math.Hypot(v.Re, v.Im) * scale
				fallback := math.Max(amp*0.05, 1e-30)
				e := err * scale
				if e == 0 {
					e = fallback
				}
				sb.WriteString(FormatRow(period, st.Code, st.Lat, st.Lon, st.X, st.Y, st.Z,
					strings.ToUpper(c), v.Re*scale, v.Im*scale, e))
				sb.WriteString("\n")
			}
		}
	}
	return sb.String()
}

func stationComp(st Station, c string, k int) (Complex, bool) {
	var arr []Complex
	switch c {
	case "zxx":
		arr = st.Zxx
	case "zxy":
		arr = st.Zxy
	case "zyx":
		arr = st.Zyx
	case "zyy":
		arr = st.Zyy
	}
	if k >= len(arr) {
		return Complex{}, false
	}
	return arr[k], true
}

// StationFromEstimate — станция из результатов оценки для одной площадки.
func StationFromEstimate(est []ImpedanceEstimate, code string, lat, lon, x, y, z float64, ap3dmt bool) Station {
	st := Station{
		Code: code, Lat: lat, Lon: lon, X: x, Y: y, Z: z,
		Zxx: make([]Complex, 0, len(est)), Zxy: make([]Complex, 0, len(est)),
		Zyx: make([]Complex, 0, len(est)), Zyy: make([]Complex, 0, len(est)),
		Error:  make([]map[string]float64, 0, len(est)),
		Coh:    make([]map[string]float64, 0, len(est)),
		Period: make([]float64, 0, len(est)),
	}
	for _, s := range est {
		conv := func(c Complex) Complex {
			if ap3dmt {
				return ImpedanceToAp3dmt(c)
			}
			return c
		}
		st.Zxx = append(st.Zxx, conv(s.Zxx))
		st.Zxy = append(st.Zxy, conv(s.Zxy))
		st.Zyx = append(st.Zyx, conv(s.Zyx))
		st.Zyy = append(st.Zyy, conv(s.Zyy))
		st.Error = append(st.Error, s.Error)
		st.Coh = append(st.Coh, s.Coherence)
		st.Period = append(st.Period, s.Period)
	}
	return st
}

package impedance

import (
	"fmt"
	"math"
	"sort"
)

// MU0 — магнитная постоянная, В·с/(А·м).
const MU0 = 4e-7 * math.Pi

// IMPEDANCE_TO_AP3DMT — перевод импеданса из (mV/km)/nT (legacy Phoenix) в
// [V/m]/[T] (AP3DMT): (1e-3 В / 1e3 м) / (1e-9 Тл) = 1e3.
const IMPEDANCE_TO_AP3DMT = 1e3

// FFT — БПФ на месте (Cooley–Tukey, radix-2), ядро exp(-i*2*pi*k*n/N).
// Длина должна быть степенью двойки.
func FFT(re, im []float64) error {
	n := len(re)
	if len(im) != n {
		return fmt.Errorf("fft: массивы re и im должны иметь одинаковую длину")
	}
	if n == 0 {
		return nil
	}
	if n&(n-1) != 0 {
		return fmt.Errorf("fft: длина %d не является степенью двойки", n)
	}

	for i, j := 1, 0; i < n; i++ {
		bit := n >> 1
		for ; j&bit != 0; bit >>= 1 {
			j ^= bit
		}
		j ^= bit
		if i < j {
			re[i], re[j] = re[j], re[i]
			im[i], im[j] = im[j], im[i]
		}
	}

	for length := 2; length <= n; length <<= 1 {
		ang := -2 * math.Pi / float64(length)
		wr := math.Cos(ang)
		wi := math.Sin(ang)
		half := length >> 1
		for i := 0; i < n; i += length {
			cr, ci := 1.0, 0.0
			for k := 0; k < half; k++ {
				ur, ui := re[i+k], im[i+k]
				vr, vi := re[i+k+half], im[i+k+half]
				tr := cr*vr - ci*vi
				ti := cr*vi + ci*vr
				re[i+k] = ur + tr
				im[i+k] = ui + ti
				re[i+k+half] = ur - tr
				im[i+k+half] = ui - ti
				ncr := cr*wr - ci*wi
				ci = cr*wi + ci*wr
				cr = ncr
			}
		}
	}
	return nil
}

// HannWindow — периодическое окно Ханна длины n (знаменатель n, не n-1).
func HannWindow(n int) []float64 {
	if n <= 0 {
		return []float64{}
	}
	if n == 1 {
		return []float64{1}
	}
	w := make([]float64, n)
	for i := 0; i < n; i++ {
		w[i] = 0.5 * (1 - math.Cos(2*math.Pi*float64(i)/float64(n)))
	}
	return w
}

// LowpassFir — НЧ-КИХ-фильтр (окно Ханна над sinc), срез cutoff задаётся
// долей частоты дискретизации (0 < cutoff < 0.5). Отклик по краям —
// периодическое (циклическое) продолжение записи. DC-усиление нормируется в 1.
func LowpassFir(x []float64, cutoff float64, taps int) []float64 {
	n := len(x)
	out := make([]float64, n)
	if n == 0 {
		return out
	}
	if n == 1 {
		out[0] = x[0]
		return out
	}
	if taps <= 0 {
		taps = 31
	}
	M := (taps - 1) / 2
	useTaps := 2*M + 1

	trans := 3.3 / float64(useTaps)
	fc := math.Min(0.49, cutoff-0.5*trans)

	h := make([]float64, useTaps)
	sum := 0.0
	for m := 0; m < useTaps; m++ {
		xw := float64(m - M)
		var sinc float64
		if xw == 0 {
			sinc = 1
		} else {
			sinc = math.Sin(math.Pi*2*fc*xw) / (math.Pi * 2 * fc * xw)
		}
		win := 0.5 * (1 - math.Cos(2*math.Pi*float64(m)/float64(useTaps-1)))
		h[m] = 2 * fc * sinc * win
		sum += h[m]
	}
	if sum != 0 {
		for m := 0; m < useTaps; m++ {
			h[m] /= sum
		}
	}

	wrap := func(j int) int {
		return ((j % n) + n) % n
	}
	for i := 0; i < n; i++ {
		acc := 0.0
		for m := 0; m < useTaps; m++ {
			acc += h[m] * x[wrap(i+m-M)]
		}
		out[i] = acc
	}
	return out
}

// DecimateSeries — децимация с предварительным антиалиасовым ФНЧ.
// Длина результата — floor(n/factor).
func DecimateSeries(x []float64, factor float64, taps int) []float64 {
	f := int(math.Round(factor))
	if f < 1 {
		f = 1
	}
	if f == 1 {
		out := make([]float64, len(x))
		copy(out, x)
		return out
	}
	cutoff := 0.5 / float64(f)
	filtered := LowpassFir(x, cutoff, taps)
	nOut := len(x) / f
	out := make([]float64, nOut)
	for i := 0; i < nOut; i++ {
		out[i] = filtered[i*f]
	}
	return out
}

func rotatePair(a, b []float64, theta float64) ([]float64, []float64) {
	if theta == 0 {
		return a, b
	}
	c, s := math.Cos(theta), math.Sin(theta)
	outA := make([]float64, len(a))
	outB := make([]float64, len(b))
	for i := range a {
		outA[i] = a[i]*c + b[i]*s
		outB[i] = -a[i]*s + b[i]*c
	}
	return outA, outB
}

// ImpedanceEstimate — оценка тензора на одной частоте.
type ImpedanceEstimate struct {
	Freq          float64
	RequestedFreq float64
	Period        float64
	NWindows      int
	Degenerate    bool
	Zxx           Complex
	Zxy           Complex
	Zyx           Complex
	Zyy           Complex
	Coherence     map[string]float64
	Error         map[string]float64
}

// EstimateParams — параметры спектральной оценки.
type EstimateParams struct {
	Ex, Ey, Hx, Hy []float64
	Fs             float64
	Frequencies    []float64
	WindowSize     int
	Overlap        float64
	Rotation       float64
}

// EstimateImpedanceSpectra — спектральная оценка тензора импеданса 2x2
// (E = Z·H) по временным рядам (велч, OLS: Z = S_EH · S_HH^(-1)).
//
// По умолчанию overlap = 0.5, rotation = 0 — см. EstimateParamsWithDefaults.
func EstimateImpedanceSpectra(p EstimateParams) ([]ImpedanceEstimate, error) {
	if p.Ex == nil || p.Ey == nil || p.Hx == nil || p.Hy == nil {
		return nil, fmt.Errorf("estimateImpedanceSpectra: нужны каналы ex, ey, hx, hy")
	}
	if !(p.Fs > 0) {
		return nil, fmt.Errorf("estimateImpedanceSpectra: не задана частота дискретизации")
	}
	n := len(p.Ex)
	if len(p.Ey) != n || len(p.Hx) != n || len(p.Hy) != n {
		return nil, fmt.Errorf("estimateImpedanceSpectra: каналы имеют разную длину")
	}
	if n == 0 {
		return []ImpedanceEstimate{}, nil
	}

	N := p.WindowSize
	if N == 0 {
		N = 1
		limit := n / 4
		if limit < 8 {
			limit = 8
		}
		for N*2 <= limit {
			N *= 2
		}
	}
	if N < 4 {
		N = 4
	}
	if n < 2*N {
		return nil, fmt.Errorf("estimateImpedanceSpectra: нужно не менее 2*%d отсчётов, получено %d", N, n)
	}
	ov := p.Overlap
	if ov < 0 {
		ov = 0
	}
	if ov > 0.95 {
		ov = 0.95
	}
	step := int(math.Round(float64(N) * (1 - ov)))
	if step < 1 {
		step = 1
	}

	hxRot, hyRot := rotatePair(p.Hx, p.Hy, p.Rotation)

	win := HannWindow(N)
	nBins := N / 2
	nWin := (n-N)/step + 1
	if nWin < 4 {
		return nil, fmt.Errorf("estimateImpedanceSpectra: слишком мало перекрывающихся окон")
	}

	ee := make([]float64, nBins*4)
	eei := make([]float64, nBins*4)
	hh := make([]float64, nBins*4)
	hhi := make([]float64, nBins*4)
	eh := make([]float64, nBins*4)
	ehi := make([]float64, nBins*4)

	bufRe := make([]float64, N)
	bufIm := make([]float64, N)

	// спектры одного окна
	sp := map[string]struct{ re, im []float64 }{}
	for _, name := range []string{"ex", "ey", "hx", "hy"} {
		sp[name] = struct{ re, im []float64 }{make([]float64, N), make([]float64, N)}
	}

	data := map[string][]float64{"ex": p.Ex, "ey": p.Ey, "hx": hxRot, "hy": hyRot}
	for w := 0; w < nWin; w++ {
		start := w * step
		for _, name := range []string{"ex", "ey", "hx", "hy"} {
			d := data[name]
			for i := 0; i < N; i++ {
				bufRe[i] = d[start+i] * win[i]
				bufIm[i] = 0
			}
			if err := FFT(bufRe, bufIm); err != nil {
				return nil, err
			}
			copy(sp[name].re, bufRe)
			copy(sp[name].im, bufIm)
		}
		accumulate(sp, ee, eei, hh, hhi, eh, ehi, nBins)
	}

	inv := 1 / float64(nWin)
	for i := range ee {
		ee[i] *= inv
		eei[i] *= inv
		hh[i] *= inv
		hhi[i] *= inv
		eh[i] *= inv
		ehi[i] *= inv
	}

	type wantedBin struct {
		requested, bin, freq float64
	}
	wanted := make([]wantedBin, 0, len(p.Frequencies))
	for _, f := range p.Frequencies {
		bin := math.Round(f * float64(N) / p.Fs)
		if !(bin >= 1 && bin < float64(nBins)) {
			continue
		}
		wanted = append(wanted, wantedBin{requested: f, bin: bin, freq: bin * p.Fs / float64(N)})
	}
	// сортировка по частоте (стабильная)
	sort.SliceStable(wanted, func(i, j int) bool { return wanted[i].freq < wanted[j].freq })

	dof := 4*nWin - 8
	if dof < 1 {
		dof = 1
	}
	out := make([]ImpedanceEstimate, 0, len(wanted))
	for _, wd := range wanted {
		out = append(out, solveAtBin(int(wd.bin), wd.freq, wd.requested, ee, eei, hh, hhi, eh, ehi, float64(dof), nWin))
	}
	return out, nil
}

func addProduct(re, im []float64, b, idx int, ar, ai, br, bi float64) {
	re[b+idx] += ar*br + ai*bi
	im[b+idx] += ai*br - ar*bi
}

func addHermitian(re, im []float64, b, idx int, ar, ai, br, bi float64) {
	rr := ar*br + ai*bi
	ri := ai*br - ar*bi
	o := b + idx
	re[o] += rr
	im[o] += ri
	if idx == 1 {
		re[b+2] += rr
		im[b+2] -= ri
	}
}

func accumulate(sp map[string]struct{ re, im []float64 }, ee, eei, hh, hhi, eh, ehi []float64, nBins int) {
	ex, ey, hx, hy := sp["ex"], sp["ey"], sp["hx"], sp["hy"]
	for k := 1; k < nBins; k++ {
		exr, exi := ex.re[k], ex.im[k]
		eyr, eyi := ey.re[k], ey.im[k]
		hxr, hxi := hx.re[k], hx.im[k]
		hyr, hyi := hy.re[k], hy.im[k]
		b := k * 4
		addHermitian(ee, eei, b, 0, exr, exi, exr, exi)
		addHermitian(ee, eei, b, 1, exr, exi, eyr, eyi)
		addHermitian(ee, eei, b, 3, eyr, eyi, eyr, eyi)

		addHermitian(hh, hhi, b, 0, hxr, hxi, hxr, hxi)
		addHermitian(hh, hhi, b, 1, hxr, hxi, hyr, hyi)
		addHermitian(hh, hhi, b, 3, hyr, hyi, hyr, hyi)

		addProduct(eh, ehi, b, 0, exr, exi, hxr, hxi)
		addProduct(eh, ehi, b, 1, exr, exi, hyr, hyi)
		addProduct(eh, ehi, b, 2, eyr, eyi, hxr, hxi)
		addProduct(eh, ehi, b, 3, eyr, eyi, hyr, hyi)
	}
}

func solveAtBin(bin int, freq, requested float64, ee, eei, hh, hhi, eh, ehi []float64, dof float64, nWin int) ImpedanceEstimate {
	b := bin * 4
	c := func(re, im []float64, idx int) Complex { return Complex{re[b+idx], im[b+idx]} }
	eeM := [2][2]Complex{{c(ee, eei, 0), c(ee, eei, 1)}, {c(ee, eei, 2), c(ee, eei, 3)}}
	hhM := [2][2]Complex{{c(hh, hhi, 0), c(hh, hhi, 1)}, {c(hh, hhi, 2), c(hh, hhi, 3)}}
	ehM := [2][2]Complex{{c(eh, ehi, 0), c(eh, ehi, 1)}, {c(eh, ehi, 2), c(eh, ehi, 3)}}

	det := hhM[0][0].Mul(hhM[1][1]).Sub(hhM[0][1].Mul(hhM[1][0]))
	detAbs := det.Abs()
	scale := hhM[0][0].Abs() * hhM[1][1].Abs()
	degenerate := !(detAbs > 1e-10*math.Max(scale, 1e-300))

	var inv [2][2]Complex
	if !degenerate {
		inv = [2][2]Complex{
			{hhM[1][1].Div(det), Complex{-1, 0}.Mul(hhM[0][1].Div(det))},
			{Complex{-1, 0}.Mul(hhM[1][0].Div(det)), hhM[0][0].Div(det)},
		}
	}

	var Z [2][2]Complex
	if !degenerate {
		for i := 0; i < 2; i++ {
			for j := 0; j < 2; j++ {
				var acc Complex
				for k := 0; k < 2; k++ {
					acc = acc.Add(ehM[i][k].Mul(inv[k][j]))
				}
				Z[i][j] = acc
			}
		}
	}

	// RSS = tr(S_EE) - 2*Re tr(Z*S_HE) + tr(Z^H Z S_HH) — как в JS-эталоне.
	she := [2][2]Complex{
		{ehM[0][0].Conj(), ehM[1][0].Conj()},
		{ehM[0][1].Conj(), ehM[1][1].Conj()},
	}
	rss := eeM[0][0].Re + eeM[1][1].Re
	var trZshe Complex
	for i := 0; i < 2; i++ {
		for j := 0; j < 2; j++ {
			trZshe = trZshe.Add(Z[i][j].Mul(she[i][j]))
		}
	}
	rss -= 2 * trZshe.Re
	var trZhZS Complex
	for i := 0; i < 2; i++ {
		for j := 0; j < 2; j++ {
			trZhZS = trZhZS.Add(Z[i][j].Conj().Mul(Z[i][j].Mul(hhM[i][j])))
		}
	}
	rss += trZhZS.Re
	if rss < 0 {
		rss = 0
	}
	sigma := math.Sqrt(rss / dof)

	var err [2][2]float64
	if !degenerate {
		err[0][0] = sigma * inv[0][0].Abs() / math.Sqrt(float64(nWin))
		err[0][1] = sigma * inv[1][1].Abs() / math.Sqrt(float64(nWin))
		err[1][0] = sigma * inv[0][0].Abs() / math.Sqrt(float64(nWin))
		err[1][1] = sigma * inv[1][1].Abs() / math.Sqrt(float64(nWin))
	}

	var coh [2][2]float64
	if !degenerate {
		coh[0][0] = partialCoherence(eeM, hhM, ehM, 0, 0)
		coh[0][1] = partialCoherence(eeM, hhM, ehM, 0, 1)
		coh[1][0] = partialCoherence(eeM, hhM, ehM, 1, 0)
		coh[1][1] = partialCoherence(eeM, hhM, ehM, 1, 1)
	}

	return ImpedanceEstimate{
		Freq:          freq,
		RequestedFreq: requested,
		Period:        1 / freq,
		NWindows:      nWin,
		Degenerate:    degenerate,
		Zxx:           Z[0][0],
		Zxy:           Z[0][1],
		Zyx:           Z[1][0],
		Zyy:           Z[1][1],
		Coherence: map[string]float64{
			"zxx": coh[0][0], "zxy": coh[0][1], "zyx": coh[1][0], "zyy": coh[1][1],
		},
		Error: map[string]float64{
			"zxx": err[0][0], "zxy": err[0][1], "zyx": err[1][0], "zyy": err[1][1],
		},
	}
}

func partialCoherence(eeM, hhM, ehM [2][2]Complex, i, j int) float64 {
	k := 1 - j
	sEHi := ehM[i][0]
	sEHk := ehM[i][k]
	sHkHj := hhM[k][j]
	sHkHk := hhM[k][k]
	sEiEi := eeM[i][i]
	sHjHj := hhM[j][j]

	denHk := sHkHk.Abs2()
	if !(denHk > 0) {
		return 0
	}
	num := sEHi.Sub(sEHk.Mul(sHkHj).Div(sHkHk))
	den1 := sEiEi.Sub(Cx(sEHk.Abs2(), 0).Div(sHkHk))
	den2 := sHjHj.Sub(Cx(sHkHj.Abs2(), 0).Div(sHkHk))
	prod := den1.Re*den2.Re - den1.Im*den2.Im
	if !(prod > 0) {
		return 0
	}
	value := num.Abs2() / prod
	if value < 0 {
		value = 0
	}
	if value > 1 {
		value = 1
	}
	return value
}

// ApparentResistivity — кажущаяся удельная сопротивляемость, Ом·м.
// В JS-эталоне обе ветки (ap3dmt/ohm) дают одинаковую формулу — сохранено как есть.
func ApparentResistivity(zre, zim, freq float64) float64 {
	if !(freq > 0) {
		return math.NaN()
	}
	z2 := zre*zre + zim*zim
	w := 2 * math.Pi * freq
	return z2 / (w * MU0)
}

// ImpedancePhaseDeg — фаза импеданса в градусах (-180..180).
func ImpedancePhaseDeg(zre, zim float64) float64 {
	return math.Atan2(zim, zre) * 180 / math.Pi
}

// HalfSpaceImpedance — импеданс однородного полупространства для сверки конвенций.
// В конвенции exp(-i*w*t) (AP3DMT) фаза = -45°, в exp(+i*w*t) — +45°.
func HalfSpaceImpedance(rho, freq float64, ap3dmt bool) Complex {
	if !(freq > 0) || !(rho > 0) {
		return Cx(math.NaN(), math.NaN())
	}
	mag := math.Sqrt(2 * math.Pi * freq * MU0 * rho)
	phase := 45.0
	if ap3dmt {
		phase = -45.0
	}
	rad := phase * math.Pi / 180
	return Cx(mag*math.Cos(rad), mag*math.Sin(rad))
}

// ImpedanceToAp3dmt — перевод оценки импеданса в конвенцию AP3DMT (exp(-i*w*t)):
// Z_ap3dmt = -conj(Z_raw) в записи JS (re = -z.re, im = z.im).
func ImpedanceToAp3dmt(z Complex) Complex {
	return Complex{Re: -z.Re, Im: z.Im}
}

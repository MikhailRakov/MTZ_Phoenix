package impedance

import (
	"math"
	"testing"
)

// synthChannels — синтетические каналы заданной длины для бенчмарков DSP.
func synthChannels(n int, fs float64) EstimateParams {
	ex := make([]float64, n)
	ey := make([]float64, n)
	hx := make([]float64, n)
	hy := make([]float64, n)
	for i := 0; i < n; i++ {
		t := float64(i) / fs
		hx[i] = math.Sin(2*math.Pi*1.0*t) + 0.3*math.Sin(2*math.Pi*3.7*t)
		hy[i] = math.Cos(2*math.Pi*1.0*t) + 0.3*math.Sin(2*math.Pi*5.1*t)
		// Zxy = 10, Zyx = -10, Zxx = Zyy = 0 (конвенция estimateImpedanceSpectra).
		ex[i] = 10 * hy[i]
		ey[i] = -10 * hx[i]
	}
	return EstimateParams{
		Ex: ex, Ey: ey, Hx: hx, Hy: hy, Fs: fs,
		Frequencies: []float64{0.01, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0},
		Overlap:     0.5,
	}
}

// BenchmarkEstimateImpedance_690k — верхняя граница по заданию: ~690 000 отсчётов (≈76.7 мин при 150 Гц).
func BenchmarkEstimateImpedance_690k(b *testing.B) {
	p := synthChannels(690000, 150)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := EstimateImpedanceSpectra(p); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkEstimateImpedance_2400Hz — высокочастотный поток (MT TS3): 2400 Гц, 60 с.
func BenchmarkEstimateImpedance_2400Hz(b *testing.B) {
	p := synthChannels(2400*60, 2400)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := EstimateImpedanceSpectra(p); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkFFT4096 — базовая операция: FFT на окне 4096.
func BenchmarkFFT4096(b *testing.B) {
	re := make([]float64, 4096)
	im := make([]float64, 4096)
	for i := range re {
		re[i] = math.Sin(float64(i))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := FFT(re, im); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkBuildPhoenixProfilesDat — форматирование Profiles.dat (40 периодов × 10 станций × 4 компоненты).
func BenchmarkBuildPhoenixProfilesDat(b *testing.B) {
	periods := StandardPeriods
	stations := make([]Station, 10)
	for i := range stations {
		stations[i] = Station{
			Code: "133281" + string(rune('A'+i)), Lat: 56.2, Lon: 112.6, Z: 200,
			Period: periods,
			Zxx:    make([]Complex, len(periods)), Zxy: make([]Complex, len(periods)),
			Zyx: make([]Complex, len(periods)), Zyy: make([]Complex, len(periods)),
		}
		for k := range periods {
			stations[i].Zxx[k] = Complex{Re: 1, Im: -1}
			stations[i].Zxy[k] = Complex{Re: 10, Im: 2}
			stations[i].Zyx[k] = Complex{Re: -10, Im: -2}
			stations[i].Zyy[k] = Complex{Re: 1, Im: 1}
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = BuildPhoenixProfilesDat(stations, periods, ProfilesOpts{})
	}
}

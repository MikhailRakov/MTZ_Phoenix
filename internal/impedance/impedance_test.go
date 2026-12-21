package impedance

import (
	"encoding/binary"
	"math"
	"strconv"
	"strings"
	"testing"
)

// --- Вспомогательные конструкторы бинарных данных (порт JS-тестов) ---

func makeNativeHeader() []byte {
	buf := make([]byte, 128)
	buf[0] = 1
	buf[1] = 1
	binary.LittleEndian.PutUint16(buf[2:], 128)
	writeAscii := func(off int, s string) {
		for i := 0; i < 8; i++ {
			if i < len(s) {
				buf[off+i] = s[i]
			}
		}
	}
	writeAscii(4, "MTU-2E")
	writeAscii(12, "1369712A")
	binary.LittleEndian.PutUint32(buf[20:], 7)
	buf[24] = 0
	binary.LittleEndian.PutUint32(buf[25:], 1)
	binary.LittleEndian.PutUint16(buf[29:], 0)
	writeAscii(31, "BCM03-B")
	writeAscii(39, "1234ABCD")
	binary.LittleEndian.PutUint32(buf[47:], 0)
	fp := []byte{0x93, 0x08, 0, 0, 0x00, 0, 0, 0}
	copy(buf[51:59], fp)
	binary.LittleEndian.PutUint16(buf[59:], 4096)
	buf[61] = 0
	buf[62] = 3
	binary.LittleEndian.PutUint32(buf[63:], 64)
	binary.LittleEndian.PutUint16(buf[67:], 0)
	binary.LittleEndian.PutUint16(buf[69:], 0)
	putF32 := func(off int, v float32) { binary.LittleEndian.PutUint32(buf[off:], math.Float32bits(v)) }
	putF32(71, 99.2825666)
	putF32(75, 56.2862666)
	putF32(79, 263)
	binary.LittleEndian.PutUint32(buf[83:], 5)
	binary.LittleEndian.PutUint32(buf[87:], 8)
	binary.LittleEndian.PutUint16(buf[105:], 3700)
	putF32(107, -1)
	putF32(111, 1)
	return buf
}

func makeNativeFrame(values []int, frameIndex, satCount int) []byte {
	buf := make([]byte, 64)
	for i := 0; i < 20; i++ {
		v := 0
		if i < len(values) {
			v = values[i]
		}
		if v < 0 {
			v += 1 << 24
		}
		buf[i*3] = byte((v >> 16) & 0xff)
		buf[i*3+1] = byte((v >> 8) & 0xff)
		buf[i*3+2] = byte(v & 0xff)
	}
	footer := uint32(frameIndex&0x0fffffff) | (uint32(satCount&7) << 28)
	binary.LittleEndian.PutUint32(buf[60:], footer)
	return buf
}

func makeLegacyBlock(fs, nch, nscan int, scans [][]int, tagLen byte) []byte {
	head := make([]byte, 32)
	head[0], head[1], head[2] = 0, 30, 12
	head[3], head[4], head[5] = 5, 6, 25
	head[6], head[7] = 4, 0x14
	binary.LittleEndian.PutUint16(head[8:], 12)
	binary.LittleEndian.PutUint16(head[10:], uint16(nscan))
	head[12] = byte(nch)
	head[13] = tagLen
	if tagLen == 32 {
		binary.LittleEndian.PutUint16(head[18:], uint16(fs))
	}
	data := make([]byte, nscan*nch*3)
	k := 0
	for s := 0; s < nscan; s++ {
		for c := 0; c < nch; c++ {
			v := 0
			if s < len(scans) && c < len(scans[s]) {
				v = scans[s][c]
			}
			if v < 0 {
				v += 1 << 24
			}
			data[k*3] = byte(v & 0xff)
			data[k*3+1] = byte((v >> 8) & 0xff)
			data[k*3+2] = byte((v >> 16) & 0xff)
			k++
		}
	}
	return append(head, data...)
}

func concat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func lcg(seed uint32) func() float64 {
	s := seed
	return func() float64 {
		s = 1664525*s + 1013904223
		return float64(s) / 4294967296.0
	}
}

func synthFromPhasors(freqs, res, ims []float64, fs float64, n int) []float64 {
	out := make([]float64, n)
	for i := 0; i < n; i++ {
		v := 0.0
		for j := range freqs {
			w := 2 * math.Pi * freqs[j] * float64(i) / fs
			v += res[j]*math.Cos(w) - ims[j]*math.Sin(w)
		}
		out[i] = v
	}
	return out
}

// --- parseNativeBin ---

func TestParseNativeBinHeaderAndSamples(t *testing.T) {
	res, err := ParseNativeBin(concat(makeNativeHeader(), makeNativeFrame([]int{0, 1000, 2000}, 0, 0)))
	if err != nil {
		t.Fatal(err)
	}
	h := res.Header
	if h.InstType != "MTU-2E" || h.InstSerial != "1369712A" || h.RecID != 7 {
		t.Fatalf("bad header: %+v", h)
	}
	if h.ChHwv != "BCM03-B" || h.SampleRate != 4096 || res.FrameSize != 64 {
		t.Fatalf("bad header fields: %+v", h)
	}
	if len(res.Samples) != 20 {
		t.Fatalf("want 20 samples, got %d", len(res.Samples))
	}
	if res.Samples[0] != 0 || res.Samples[1] != 1000 || res.Samples[2] != 2000 {
		t.Fatalf("samples: %v", res.Samples[:3])
	}
	if math.Abs(float64(h.GpsLat)-56.2862666) > 1e-4 || math.Abs(float64(h.GpsLong)-99.2825666) > 1e-4 {
		t.Fatalf("gps: %v %v", h.GpsLat, h.GpsLong)
	}
}

func TestParseNativeBinSignedAndSaturation(t *testing.T) {
	vals := []int{-1, -8388608, -2, 5}
	res, err := ParseNativeBin(concat(makeNativeHeader(), makeNativeFrame(vals, 0, 0)))
	if err != nil {
		t.Fatal(err)
	}
	want := []float64{-1, -8388608, -2, 5}
	for i, w := range want {
		if res.Samples[i] != w {
			t.Fatalf("samples[%d]=%v want %v", i, res.Samples[i], w)
		}
	}
	res, _ = ParseNativeBin(concat(makeNativeHeader(), makeNativeFrame([]int{1}, 0, 5)))
	if res.Saturations != 5 {
		t.Fatalf("saturations=%d", res.Saturations)
	}
}

func TestParseNativeBinMissingFrames(t *testing.T) {
	buf := concat(makeNativeHeader(),
		makeNativeFrame([]int{1, 2, 3}, 0, 0),
		makeNativeFrame([]int{4, 5, 6}, 1, 0),
		makeNativeFrame([]int{7, 8, 9}, 3, 0))
	res, err := ParseNativeBin(buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Samples) != 60 {
		t.Fatalf("samples=%d", len(res.Samples))
	}
	if len(res.MissingFrames) != 1 || res.MissingFrames[0] != 2 {
		t.Fatalf("missing=%v", res.MissingFrames)
	}
	if res.Saturations != 0 {
		t.Fatalf("sat=%d", res.Saturations)
	}
}

func TestParseNativeBinEmptyFrames(t *testing.T) {
	res, err := ParseNativeBin(makeNativeHeader())
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Samples) != 0 {
		t.Fatalf("samples=%d", len(res.Samples))
	}
}

func TestParseNativeBinTooShort(t *testing.T) {
	if _, err := ParseNativeBin(make([]byte, 10)); err == nil {
		t.Fatal("expected error for short file")
	}
}

// --- nativeGains / nativeSampleToVolts ---

func TestNativeGains(t *testing.T) {
	h := NativeHeader{ChHwv: "BCM03-B", ConfFp: [8]byte{0x93, 0x08, 0, 0, 0, 0, 0, 0}}
	g := NativeGainsFor(h)
	if g.ChannelType != "E" || g.MainGain != 16 || g.PreampGain != 4 || g.AttenuatorGain != 1 || g.IntrinsicGain != 0.5 || g.TotalGain != 32 {
		t.Fatalf("gains: %+v", g)
	}
	h2 := NativeHeader{ChHwv: "BCM03-B", ConfFp: [8]byte{0x80, 0x01, 0, 0, 0, 0, 0, 0}}
	g2 := NativeGainsFor(h2)
	if g2.ChannelType != "H" || g2.IntrinsicGain != 1 || g2.PreampGain != 1 {
		t.Fatalf("gains H: %+v", g2)
	}
	h3 := NativeHeader{ChHwv: "BCM06-B", ConfFp: [8]byte{0x93, 0x08, 0, 0, 0x01, 0, 0, 0}}
	g3 := NativeGainsFor(h3)
	if math.Abs(g3.AttenuatorGain-523.0/5223.0) > 1e-12 || g3.MainGain != 6 {
		t.Fatalf("gains BCM06: %+v", g3)
	}
	h4 := NativeHeader{ChHwv: "BCM06-B", ConfFp: [8]byte{0x93, 0x01, 0, 0, 0x01, 0, 0, 0}}
	g4 := NativeGainsFor(h4)
	if g4.ChannelType != "H" || g4.PreampGain != 1 || g4.AttenuatorGain != 1 {
		t.Fatalf("gains H attenuator: %+v", g4)
	}
}

func TestNativeSampleToVolts(t *testing.T) {
	h := NativeHeader{ChHwv: "BCM03-B", ConfFp: [8]byte{0x93, 0x08, 0, 0, 0, 0, 0, 0}}
	k := NativeSampleToVolts(h, 5)
	want := (5.0 / 32.0) / 2147483648.0
	if math.Abs(k-want) > 1e-24 {
		t.Fatalf("k=%v want %v", k, want)
	}
}

// --- parseDecimatedBin ---

func TestParseDecimatedSegmented(t *testing.T) {
	head := makeNativeHeader()
	sub := make([]byte, 32)
	binary.LittleEndian.PutUint32(sub[0:], 123456)
	binary.LittleEndian.PutUint32(sub[4:], 3)
	binary.LittleEndian.PutUint16(sub[8:], 0)
	binary.LittleEndian.PutUint16(sub[10:], 0)
	binary.LittleEndian.PutUint32(sub[12:], math.Float32bits(-2))
	binary.LittleEndian.PutUint32(sub[16:], math.Float32bits(2))
	binary.LittleEndian.PutUint32(sub[20:], math.Float32bits(0))
	data := make([]byte, 12)
	for i, v := range []float32{1.5, -2.5, 3.5} {
		binary.LittleEndian.PutUint32(data[i*4:], math.Float32bits(v))
	}
	res, err := ParseDecimatedBin(concat(head, sub, data), true)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Samples) != 3 || math.Abs(res.Samples[1]+2.5) > 1e-6 {
		t.Fatalf("samples: %v", res.Samples)
	}
	if len(res.Records) != 1 || res.Records[0].Timestamp != 123456 {
		t.Fatalf("records: %+v", res.Records)
	}
}

func TestParseDecimatedContinuous(t *testing.T) {
	head := makeNativeHeader()
	data := make([]byte, 16)
	for i := 0; i < 4; i++ {
		binary.LittleEndian.PutUint32(data[i*4:], math.Float32bits(float32(i)+0.5))
	}
	res, err := ParseDecimatedBin(concat(head, data), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Samples) != 4 || math.Abs(res.Samples[3]-3.5) > 1e-6 {
		t.Fatalf("samples: %v", res.Samples)
	}
}

// --- parseLegacyTsn ---

func TestParseLegacyTsn(t *testing.T) {
	scans := [][]int{{1, 2, 3, 4, 5}, {6, 7, 8, 9, 10}, {11, 12, 13, 14, 15}}
	res, err := ParseLegacyTsn(makeLegacyBlock(256, 5, 3, scans, 32))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Blocks) != 1 {
		t.Fatalf("blocks=%d", len(res.Blocks))
	}
	b := res.Blocks[0]
	if b.Fs != 256 || b.Nch != 5 || b.Nscan != 3 {
		t.Fatalf("block: %+v", b)
	}
	if strings.Join(b.ChannelOrder, ",") != "ex,ey,hx,hy,hz" {
		t.Fatalf("order: %v", b.ChannelOrder)
	}
	if len(b.Channels["ex"]) != 3 || b.Channels["ex"][0] != 1 || b.Channels["ex"][2] != 11 {
		t.Fatalf("ex: %v", b.Channels["ex"])
	}
	if b.Channels["hz"][2] != 15 {
		t.Fatalf("hz: %v", b.Channels["hz"])
	}
}

func TestParseLegacyTsnChannelOrder4(t *testing.T) {
	res, err := ParseLegacyTsn(makeLegacyBlock(128, 4, 2, [][]int{{1, 2, 3, 4}, {5, 6, 7, 8}}, 32))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(res.Blocks[0].ChannelOrder, ",") != "ex1,ex2,ex3,hy" {
		t.Fatalf("order: %v", res.Blocks[0].ChannelOrder)
	}
}

func TestParseLegacyTsnMultipleBlocks(t *testing.T) {
	b1 := makeLegacyBlock(256, 5, 1, [][]int{{1, 2, 3, 4, 5}}, 32)
	b2 := makeLegacyBlock(256, 5, 1, [][]int{{6, 7, 8, 9, 10}}, 32)
	res, err := ParseLegacyTsn(concat(b1, b2))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Blocks) != 2 || res.Blocks[1].Channels["ex"][0] != 6 {
		t.Fatalf("blocks: %+v", res.Blocks)
	}
}

func TestParseLegacyTsnV5Rejected(t *testing.T) {
	_, err := ParseLegacyTsn(makeLegacyBlock(256, 5, 1, [][]int{{1, 2, 3, 4, 5}}, 64))
	if err == nil || !strings.Contains(err.Error(), "V5-2000") {
		t.Fatalf("err=%v", err)
	}
}

// --- legacyChannelScale ---

func TestLegacyChannelScale(t *testing.T) {
	tags := map[string]any{"FSCV": 6.4, "EGN": 40.0, "EXLN": 50.0, "HGN": 3.0, "HATT": 0.233, "HNOM": 1000.0}
	e := LegacyChannelScale(tags, "ex")
	h := LegacyChannelScale(tags, "hx")
	if e == nil || e.Unit != "mV/km" {
		t.Fatalf("e=%+v", e)
	}
	if h == nil || h.Unit != "nT" {
		t.Fatalf("h=%+v", h)
	}
	wantE := 6.4 / 8388608.0 * 1000 / 40 / 50 * 1000
	if math.Abs(e.Factor-wantE) > 1e-12 {
		t.Fatalf("e.factor=%v want %v", e.Factor, wantE)
	}
	wantH := 6.4 / 8388608.0 * 1000 / 3 / 0.233 / 1000
	if math.Abs(h.Factor-wantH) > 1e-12 {
		t.Fatalf("h.factor=%v want %v", h.Factor, wantH)
	}
	if LegacyChannelScale(map[string]any{}, "ex") != nil {
		t.Fatal("expected nil")
	}
	if LegacyChannelScale(map[string]any{"FSCV": 6.4}, "hx") != nil {
		t.Fatal("expected nil for hx")
	}
}

// --- DSP ---

func TestFFTPeakAndParseval(t *testing.T) {
	n := 64
	re := synthFromPhasors([]float64{8}, []float64{1}, []float64{0}, float64(n), n)
	im := make([]float64, n)
	if err := FFT(re, im); err != nil {
		t.Fatal(err)
	}
	peak := 0
	for k := 1; k < n/2; k++ {
		if math.Abs(re[k]) > math.Abs(re[peak]) {
			peak = k
		}
	}
	if peak != 8 {
		t.Fatalf("peak=%d", peak)
	}
	if math.Abs(math.Abs(re[8])-float64(n)/2) > 1e-9 {
		t.Fatalf("re[8]=%v", re[8])
	}
	if math.Abs(im[8]) > 1e-9 {
		t.Fatalf("im[8]=%v", im[8])
	}

	// Parseval
	n2 := 32
	re2 := make([]float64, n2)
	im2 := make([]float64, n2)
	for i := 0; i < n2; i++ {
		re2[i] = math.Sin(float64(i)) + 0.3*math.Cos(3*float64(i))
	}
	orig := append([]float64(nil), re2...)
	if err := FFT(re2, im2); err != nil {
		t.Fatal(err)
	}
	e0, e1 := 0.0, 0.0
	for i := 0; i < n2; i++ {
		e0 += orig[i] * orig[i]
		e1 += re2[i]*re2[i] + im2[i]*im2[i]
	}
	if math.Abs(e1/float64(n2)-e0) > 1e-9 {
		t.Fatalf("parseval e1/n=%v e0=%v", e1/float64(n2), e0)
	}
}

func TestFFTRejectsNonPow2(t *testing.T) {
	if err := FFT(make([]float64, 12), make([]float64, 12)); err == nil {
		t.Fatal("expected error")
	}
}

func TestHannWindow(t *testing.T) {
	if len(HannWindow(0)) != 0 {
		t.Fatal("empty expected")
	}
	w := HannWindow(8)
	if len(w) != 8 || w[0] != 0 {
		t.Fatalf("w=%v", w)
	}
	for _, v := range w {
		if v < 0 || v > 1 {
			t.Fatalf("value out of range: %v", v)
		}
	}
	if math.Abs(w[1]-w[7]) > 1e-12 {
		t.Fatal("not periodic")
	}
	N := 64
	ww := HannWindow(N)
	for _, m := range []int{2, 3, 8, 16, 32} {
		re, im := 0.0, 0.0
		for j := 0; j < N; j++ {
			a := -2 * math.Pi * float64(m) * float64(j) / float64(N)
			re += ww[j] * math.Cos(a)
			im += ww[j] * math.Sin(a)
		}
		if math.Hypot(re, im)/float64(N) >= 1e-15 {
			t.Fatalf("W(%d) не обнулилось", m)
		}
	}
}

func TestLowpassFirDC(t *testing.T) {
	x := make([]float64, 64)
	for i := range x {
		x[i] = 2.5
	}
	y := LowpassFir(x, 0.25, 31)
	if len(y) != len(x) {
		t.Fatal("len")
	}
	for _, v := range y {
		if math.Abs(v-2.5) > 1e-9 {
			t.Fatalf("v=%v", v)
		}
	}
}

func TestLowpassFirSuppress(t *testing.T) {
	n := 256
	x := synthFromPhasors([]float64{40}, []float64{1}, []float64{0}, 128, n)
	y := LowpassFir(x, 0.25, 31)
	amp := 0.0
	for _, v := range y {
		if math.Abs(v) > amp {
			amp = math.Abs(v)
		}
	}
	if amp >= 0.05 {
		t.Fatalf("amp=%v", amp)
	}
}

func TestDecimateSeries(t *testing.T) {
	x := make([]float64, 100)
	for i := range x {
		x[i] = 3
	}
	y := DecimateSeries(x, 4, 31)
	if len(y) != 25 {
		t.Fatalf("len=%d", len(y))
	}
	for _, v := range y {
		if math.Abs(v-3) > 1e-9 {
			t.Fatalf("v=%v", v)
		}
	}
}

// --- estimateImpedanceSpectra ---

type zTrue struct {
	zxx, zxy, zyx, zyy Complex
}

var zTrueFixture = zTrue{
	zxx: Complex{0.30, -0.40}, zxy: Complex{-0.10, 0.05},
	zyx: Complex{0.12, 0.07}, zyy: Complex{-0.22, 0.31},
}

func synthSite(fs float64, n int, freq float64, Z zTrue, noiseAmp float64, seed uint32, segment int) (ex, ey, hx, hy []float64) {
	rnd := lcg(seed)
	ex = make([]float64, n)
	ey = make([]float64, n)
	hx = make([]float64, n)
	hy = make([]float64, n)
	w := 2 * math.Pi * freq / fs
	for s := 0; s*segment < n; s++ {
		axr := rnd() - 0.5
		axi := rnd() - 0.5
		ayr := rnd() - 0.5
		ayi := rnd() - 0.5
		bxr := Z.zxx.Re*axr - Z.zxx.Im*axi + Z.zxy.Re*ayr - Z.zxy.Im*ayi
		bxi := Z.zxx.Re*axi + Z.zxx.Im*axr + Z.zxy.Re*ayi + Z.zxy.Im*ayr
		byr := Z.zyx.Re*axr - Z.zyx.Im*axi + Z.zyy.Re*ayr - Z.zyy.Im*ayi
		byi := Z.zyx.Re*axi + Z.zyx.Im*axr + Z.zyy.Re*ayi + Z.zyy.Im*ayr
		end := (s + 1) * segment
		if end > n {
			end = n
		}
		for i := s * segment; i < end; i++ {
			c := math.Cos(w * float64(i))
			si := math.Sin(w * float64(i))
			hx[i] = axr*c - axi*si
			hy[i] = ayr*c - ayi*si
			ex[i] = bxr*c - bxi*si
			ey[i] = byr*c - byi*si
		}
	}
	if noiseAmp > 0 {
		rn := lcg(seed + 991)
		for i := 0; i < n; i++ {
			ex[i] += noiseAmp * (rn() - 0.5)
			ey[i] += noiseAmp * (rn() - 0.5)
			hx[i] += noiseAmp * 0.3 * (rn() - 0.5)
			hy[i] += noiseAmp * 0.3 * (rn() - 0.5)
		}
	}
	return
}

func TestEstimateImpedanceSpectraRecoversZ(t *testing.T) {
	fs := 64.0
	n := 256
	ex, ey, hx, hy := synthSite(fs, n, 4, zTrueFixture, 0, 7, 64)
	res, err := EstimateImpedanceSpectra(EstimateParams{
		Ex: ex, Ey: ey, Hx: hx, Hy: hy, Fs: fs, Frequencies: []float64{4}, WindowSize: 64, Overlap: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 {
		t.Fatalf("len=%d", len(res))
	}
	r := res[0]
	if math.Abs(r.Freq-4) > 1e-9 {
		t.Fatalf("freq=%v", r.Freq)
	}
	check := func(name string, got, want Complex) {
		if math.Abs(got.Re-want.Re) > 1e-6 || math.Abs(got.Im-want.Im) > 1e-6 {
			t.Fatalf("%s=%+v want %+v", name, got, want)
		}
	}
	check("zxx", r.Zxx, zTrueFixture.zxx)
	check("zxy", r.Zxy, zTrueFixture.zxy)
	check("zyx", r.Zyx, zTrueFixture.zyx)
	check("zyy", r.Zyy, zTrueFixture.zyy)
	if r.Coherence["zxx"] <= 0.99 {
		t.Fatalf("coh=%v", r.Coherence["zxx"])
	}
	amp := math.Hypot(r.Zxx.Re, r.Zxx.Im)
	if math.IsNaN(r.Error["zxx"]) || math.IsInf(r.Error["zxx"], 0) || r.Error["zxx"] >= 0.05*amp {
		t.Fatalf("err=%v amp=%v", r.Error["zxx"], amp)
	}
}

func TestEstimateImpedanceNoiseDegrades(t *testing.T) {
	fs := 64.0
	n := 256
	run := func(noise float64) ImpedanceEstimate {
		ex, ey, hx, hy := synthSite(fs, n, 4, zTrueFixture, noise, 7, 64)
		res, err := EstimateImpedanceSpectra(EstimateParams{
			Ex: ex, Ey: ey, Hx: hx, Hy: hy, Fs: fs, Frequencies: []float64{4}, WindowSize: 64, Overlap: 0,
		})
		if err != nil {
			t.Fatal(err)
		}
		return res[0]
	}
	clean := run(0.1)
	noisy := run(0.6)
	if !(noisy.Coherence["zxx"] < clean.Coherence["zxx"]) {
		t.Fatalf("coherence did not fall: %v vs %v", noisy.Coherence["zxx"], clean.Coherence["zxx"])
	}
	if !(noisy.Error["zxx"] > clean.Error["zxx"]) {
		t.Fatalf("error did not grow: %v vs %v", noisy.Error["zxx"], clean.Error["zxx"])
	}
}

func TestEstimateImpedancePhase(t *testing.T) {
	fs := 64.0
	n := 256
	Z := zTrue{zxx: Complex{0, -0.5}}
	ex, ey, hx, hy := synthSite(fs, n, 4, Z, 0, 7, 64)
	res, err := EstimateImpedanceSpectra(EstimateParams{
		Ex: ex, Ey: ey, Hx: hx, Hy: hy, Fs: fs, Frequencies: []float64{4}, WindowSize: 64, Overlap: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	phase := ImpedancePhaseDeg(res[0].Zxx.Re, res[0].Zxx.Im)
	if math.Abs(phase-(-90)) > 1e-3 {
		t.Fatalf("phase=%v", phase)
	}
}

func TestEstimateImpedanceSortsAndFilters(t *testing.T) {
	fs := 64.0
	n := 512
	ex, ey, hx, hy := synthSite(fs, n, 4, zTrueFixture, 0, 7, 128)
	res, err := EstimateImpedanceSpectra(EstimateParams{
		Ex: ex, Ey: ey, Hx: hx, Hy: hy, Fs: fs, Frequencies: []float64{8, 2}, WindowSize: 128, Overlap: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 2 || math.Abs(res[0].Freq-2) > 1e-9 || math.Abs(res[1].Freq-8) > 1e-9 {
		t.Fatalf("freqs: %+v", res)
	}
	if math.Abs(res[0].Period-0.5) > 1e-9 || math.Abs(res[1].Period-0.125) > 1e-9 {
		t.Fatalf("periods: %+v", res)
	}
	// вне полосы Найквиста
	res2, _ := EstimateImpedanceSpectra(EstimateParams{
		Ex: ex, Ey: ey, Hx: hx, Hy: hy, Fs: fs, Frequencies: []float64{4, 200}, WindowSize: 64, Overlap: 0,
	})
	if len(res2) != 1 || math.Abs(res2[0].Freq-4) > 1e-9 {
		t.Fatalf("filtered: %+v", res2)
	}
}

func TestApparentResistivityAndConventions(t *testing.T) {
	rho := ApparentResistivity(1e-3, 0, 1)
	want := 1e-6 / (2 * math.Pi * 4e-7 * math.Pi)
	if math.Abs(rho-want) > 1e-12 {
		t.Fatalf("rho=%v want=%v", rho, want)
	}
	if !math.IsNaN(ApparentResistivity(1, 0, 0)) {
		t.Fatal("expected NaN")
	}
	z := ImpedanceToAp3dmt(Complex{3, -4})
	if z.Re != -3 || z.Im != -4 {
		t.Fatalf("z=%+v", z)
	}
}

// --- Profiles.dat ---

func TestBuildPhoenixProfilesDat(t *testing.T) {
	st := Station{
		Code: "056-017", Lat: 56.2862666, Lon: 99.2825666, Z: 263,
		Zxx: []Complex{{1e-3, -1e-3}}, Zxy: []Complex{{2e-3, 0}},
		Zyx: []Complex{{0, 1e-3}}, Zyy: []Complex{{-1e-3, -2e-3}},
		Coh:   []map[string]float64{{"zxx": 0.9}},
		Error: []map[string]float64{{"zxx": 1e-4}},
	}
	txt := BuildPhoenixProfilesDat([]Station{st}, []float64{10}, ProfilesOpts{})
	for _, want := range []string{">  Full_Impedance", ">  exp(-i\\omega t)", ">  [V/m]/[T]", ">  1 1"} {
		if !strings.Contains(txt, want) {
			t.Fatalf("missing %q in %q", want, txt)
		}
	}
	var dataLines []string
	for _, l := range strings.Split(txt, "\n") {
		if l != "" && !strings.HasPrefix(l, "#") && !strings.HasPrefix(l, ">") {
			dataLines = append(dataLines, l)
		}
	}
	if len(dataLines) != 4 {
		t.Fatalf("lines=%d: %v", len(dataLines), dataLines)
	}
	parts := strings.Fields(dataLines[0])
	if len(parts) != 11 {
		t.Fatalf("parts=%d: %v", len(parts), parts)
	}
	if parts[0] != "1.000000E+01" || parts[1] != "056-017" || parts[7] != "ZXX" {
		t.Fatalf("parts: %v", parts)
	}
	if math.Abs(parseFloat(parts[8])-1e-3) > 1e-9 || math.Abs(parseFloat(parts[9])+1e-3) > 1e-9 {
		t.Fatalf("values: %v", parts)
	}
	if math.Abs(parseFloat(parts[2])-56.2862666) > 1e-6 || math.Abs(parseFloat(parts[3])-99.2825666) > 1e-6 {
		t.Fatalf("coords: %v", parts)
	}
}

func TestBuildPhoenixProfilesDatScale(t *testing.T) {
	if IMPEDANCE_TO_AP3DMT != 1e3 {
		t.Fatal("scale constant")
	}
	st := Station{
		Code: "000-000",
		Zxx:  []Complex{{1, 0}}, Zxy: []Complex{{0, 0}}, Zyx: []Complex{{0, 0}}, Zyy: []Complex{{0, 0}},
		Coh:   []map[string]float64{{"zxx": 1}},
		Error: []map[string]float64{{"zxx": 0}},
	}
	txt := BuildPhoenixProfilesDat([]Station{st}, []float64{1}, ProfilesOpts{ImpedanceScale: IMPEDANCE_TO_AP3DMT})
	var line string
	for _, l := range strings.Split(txt, "\n") {
		f := strings.Fields(l)
		if len(f) == 11 && f[7] == "ZXX" {
			line = l
			break
		}
	}
	if line == "" {
		t.Fatalf("ZXX line not found in %q", txt)
	}
	parts := strings.Fields(line)
	if math.Abs(parseFloat(parts[8])-1e3) > 1e-3 {
		t.Fatalf("scaled=%v", parts[8])
	}
}

func parseFloat(s string) float64 {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		panic(err)
	}
	return f
}

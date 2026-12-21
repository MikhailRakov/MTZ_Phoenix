package impedance

import (
	"encoding/binary"
	"fmt"
	"math"
)

// NativeHeader — заголовок файла нового поколения (DAA09), 128 байт.
type NativeHeader struct {
	FileType       uint8
	FileVersion    uint8
	HeaderSize     uint16
	InstType       string
	InstSerial     string
	RecID          uint32
	ChID           uint8
	FileSequence   uint32
	FragPeriod     uint16
	ChHwv          string
	ChSer          string
	ChFir          uint32
	ConfFp         [8]byte
	SampleRateBase uint16
	SampleRateExp  int8
	SampleRate     float64
	FrameSize      uint32
	GpsLong        float32
	GpsLat         float32
	Altitude       float32
}

// NativeResult — результат разбора native .bin.
type NativeResult struct {
	Header        NativeHeader
	Samples       []float64
	FrameSize     int
	Saturations   int
	MissingFrames []int
	NFrames       int
}

// readAscii — ASCII-строка из фиксированного поля (с обрезкой по нулям), trim пробелов.
func readAscii(b []byte, off, n int) string {
	end := off + n
	if end > len(b) {
		end = len(b)
	}
	if off >= len(b) {
		return ""
	}
	s := b[off:end]
	for i, c := range s {
		if c == 0 {
			s = s[:i]
			break
		}
	}
	return trimSpace(string(s))
}

func trimSpace(s string) string {
	i, j := 0, len(s)
	for i < j && (s[i] == ' ' || s[i] == '\t' || s[i] == '\r' || s[i] == '\n') {
		i++
	}
	for j > i && (s[j-1] == ' ' || s[j-1] == '\t' || s[j-1] == '\r' || s[j-1] == '\n') {
		j--
	}
	return s[i:j]
}

// readInt24 — знаковое 24-битное число из трёх байт.
func readInt24(b []byte, off int, littleEndian bool) int32 {
	b0, b1, b2 := b[off], b[off+1], b[off+2]
	var v int32
	if littleEndian {
		v = int32(b0) | int32(b1)<<8 | int32(b2)<<16
	} else {
		v = int32(b0)<<16 | int32(b1)<<8 | int32(b2)
	}
	if v&0x800000 != 0 {
		v -= 1 << 24
	}
	return v
}

// ParseNativeBin разбирает файл нового поколения (DAA09): 128-байтный заголовок
// + кадры фиксированного размера (20 сэмплов по 3 байта big-endian + 4 байта
// «подвал» с номером кадра и счётчиком сатураций).
func ParseNativeBin(buf []byte) (*NativeResult, error) {
	if len(buf) < 128 {
		return nil, fmt.Errorf("parseNativeBin: файл короче заголовка (128 байт)")
	}
	var h NativeHeader
	h.FileType = buf[0]
	h.FileVersion = buf[1]
	h.HeaderSize = binary.LittleEndian.Uint16(buf[2:])
	h.InstType = readAscii(buf, 4, 8)
	h.InstSerial = readAscii(buf, 12, 8)
	h.RecID = binary.LittleEndian.Uint32(buf[20:])
	h.ChID = buf[24]
	h.FileSequence = binary.LittleEndian.Uint32(buf[25:])
	h.FragPeriod = binary.LittleEndian.Uint16(buf[29:])
	h.ChHwv = readAscii(buf, 31, 8)
	h.ChSer = readAscii(buf, 39, 8)
	h.ChFir = binary.LittleEndian.Uint32(buf[47:])
	copy(h.ConfFp[:], buf[51:59])
	h.SampleRateBase = binary.LittleEndian.Uint16(buf[59:])
	h.SampleRateExp = int8(buf[61])
	h.SampleRate = float64(h.SampleRateBase) * math.Pow(2, float64(h.SampleRateExp))
	h.FrameSize = binary.LittleEndian.Uint32(buf[63:])
	h.GpsLong = math.Float32frombits(binary.LittleEndian.Uint32(buf[71:]))
	h.GpsLat = math.Float32frombits(binary.LittleEndian.Uint32(buf[75:]))
	h.Altitude = math.Float32frombits(binary.LittleEndian.Uint32(buf[79:]))

	frameSize := int(h.FrameSize)
	if frameSize == 0 {
		frameSize = 64
	}
	samplesPerFrame := (frameSize - 4) / 3
	if samplesPerFrame <= 0 {
		return nil, fmt.Errorf("parseNativeBin: некорректный размер кадра %d", frameSize)
	}

	res := &NativeResult{
		Header:        h,
		FrameSize:     frameSize,
		Samples:       make([]float64, 0, ((len(buf)-128)/frameSize)*samplesPerFrame),
		MissingFrames: []int{},
	}

	expected := 0
	nFrames := 0
	for off := 128; off+frameSize <= len(buf); off += frameSize {
		for i := 0; i < samplesPerFrame; i++ {
			res.Samples = append(res.Samples, float64(readInt24(buf, off+i*3, false)))
		}
		footer := binary.LittleEndian.Uint32(buf[off+frameSize-4:])
		frameIndex := int(footer & 0x0fffffff)
		res.Saturations += int((footer >> 28) & 0x07)
		if nFrames > 0 && frameIndex != expected {
			for miss := expected; miss < frameIndex; miss++ {
				res.MissingFrames = append(res.MissingFrames, miss)
			}
		}
		expected = frameIndex + 1
		nFrames++
	}
	res.NFrames = nFrames
	return res, nil
}

// DecimatedHeader — минимальный заголовок децимарованных файлов.
type DecimatedHeader struct {
	InstType   string
	InstSerial string
	ChHwv      string
	ChSer      string
	SampleRate float64
	GpsLong    float32
	GpsLat     float32
	Altitude   float32
}

// DecimatedRecord — запись сегментированного файла (.td_24k).
type DecimatedRecord struct {
	Timestamp       uint32
	SamplesInRecord uint32
	SatCount        uint16
	MissCount       uint16
	Min             float32
	Max             float32
	Flag            float32
	Values          []float64
}

// DecimatedResult — результат разбора децимарованного файла.
type DecimatedResult struct {
	Header  DecimatedHeader
	Samples []float64
	Records []DecimatedRecord
}

// ParseDecimatedBin разбирает децимарованные файлы:
//   - segmented = true  (.td_24k): после заголовка идут записи с 32-байтным
//     субзаголовком (метка времени, число сэмплов, счётчики) и float32-данными;
//   - segmented = false (.td_150): непрерывный поток float32 без субзаголовков.
func ParseDecimatedBin(buf []byte, segmented bool) (*DecimatedResult, error) {
	if len(buf) < 128 {
		return nil, fmt.Errorf("parseDecimatedBin: файл короче заголовка (128 байт)")
	}
	var h DecimatedHeader
	h.InstType = readAscii(buf, 4, 8)
	h.InstSerial = readAscii(buf, 12, 8)
	h.ChHwv = readAscii(buf, 31, 8)
	h.ChSer = readAscii(buf, 39, 8)
	base := binary.LittleEndian.Uint16(buf[59:])
	exp := int8(buf[61])
	h.SampleRate = float64(base) * math.Pow(2, float64(exp))
	h.GpsLong = math.Float32frombits(binary.LittleEndian.Uint32(buf[71:]))
	h.GpsLat = math.Float32frombits(binary.LittleEndian.Uint32(buf[75:]))
	h.Altitude = math.Float32frombits(binary.LittleEndian.Uint32(buf[79:]))

	res := &DecimatedResult{Header: h, Records: []DecimatedRecord{}}
	if !segmented {
		n := (len(buf) - 128) / 4
		res.Samples = make([]float64, n)
		for i := 0; i < n; i++ {
			res.Samples[i] = float64(math.Float32frombits(binary.LittleEndian.Uint32(buf[128+i*4:])))
		}
		return res, nil
	}

	off := 128
	for off+32 <= len(buf) {
		rec := DecimatedRecord{
			Timestamp:       binary.LittleEndian.Uint32(buf[off:]),
			SamplesInRecord: binary.LittleEndian.Uint32(buf[off+4:]),
			SatCount:        binary.LittleEndian.Uint16(buf[off+8:]),
			MissCount:       binary.LittleEndian.Uint16(buf[off+10:]),
			Min:             math.Float32frombits(binary.LittleEndian.Uint32(buf[off+12:])),
			Max:             math.Float32frombits(binary.LittleEndian.Uint32(buf[off+16:])),
			Flag:            math.Float32frombits(binary.LittleEndian.Uint32(buf[off+20:])),
			Values:          []float64{},
		}
		off += 32
		nAvail := (len(buf) - off) / 4
		if nAvail < 0 {
			nAvail = 0
		}
		n := int(rec.SamplesInRecord)
		if n > nAvail {
			n = nAvail
		}
		for i := 0; i < n; i++ {
			v := float64(math.Float32frombits(binary.LittleEndian.Uint32(buf[off+i*4:])))
			rec.Values = append(rec.Values, v)
			res.Samples = append(res.Samples, v)
		}
		off += n * 4
		res.Records = append(res.Records, rec)
	}
	return res, nil
}

// LegacyDatetime — дата/время блока legacy .TSN.
type LegacyDatetime struct {
	Sec, Min, Hour, Day, Month, Year, Weekday, Century uint8
}

// LegacyBlock — один блок legacy .TSN.
type LegacyBlock struct {
	Fs           float64
	Nch          int
	Nscan        int
	Boxnum       uint16
	Datetime     LegacyDatetime
	ChannelOrder []string
	Channels     map[string][]float64
}

// LegacyResult — результат разбора legacy .TSN.
type LegacyResult struct {
	Blocks []LegacyBlock
}

func legacyChannelOrder(nch int) []string {
	if nch == 5 {
		return []string{"ex", "ey", "hx", "hy", "hz"}
	}
	if nch == 4 {
		return []string{"ex1", "ex2", "ex3", "hy"}
	}
	if nch == 3 {
		return []string{"ex", "ey", "hx"}
	}
	names := make([]string, nch)
	for i := 0; i < nch; i++ {
		switch {
		case i < 2:
			names[i] = fmt.Sprintf("e%d", i+1)
		default:
			names[i] = fmt.Sprintf("h%d", i-1)
		}
	}
	return names
}

// ParseLegacyTsn разбирает legacy .TSN: последовательность блоков, каждый —
// 32-байтный заголовок и nscan*nch 24-битных знаковых сэмплов (little-endian),
// деинтерливинг по каналам: отсчёты идут «снимок за снимком, в каждом — все каналы».
func ParseLegacyTsn(buf []byte) (*LegacyResult, error) {
	res := &LegacyResult{Blocks: []LegacyBlock{}}
	off := 0
	for off+32 <= len(buf) {
		tagLen := buf[off+13]
		if tagLen != 32 {
			return nil, fmt.Errorf("parseLegacyTsn: формат V5-2000 (tagLen=%d) не поддерживается, ожидается блок с 32-байтным тегом", tagLen)
		}
		nscan := int(binary.LittleEndian.Uint16(buf[off+10:]))
		nch := int(buf[off+12])
		fs := float64(binary.LittleEndian.Uint16(buf[off+18:]))
		dt := LegacyDatetime{
			Sec: buf[off], Min: buf[off+1], Hour: buf[off+2], Day: buf[off+3],
			Month: buf[off+4], Year: buf[off+5], Weekday: buf[off+6], Century: buf[off+7],
		}
		boxnum := binary.LittleEndian.Uint16(buf[off+8:])

		total := nscan * nch
		dataOff := off + 32
		avail := (len(buf) - dataOff) / 3
		n := total
		if n > avail {
			n = avail
		}

		order := legacyChannelOrder(nch)
		channels := make(map[string][]float64, len(order))
		for _, name := range order {
			channels[name] = []float64{}
		}

		k := 0
		for s := 0; s < nscan; s++ {
			for c := 0; c < nch; c++ {
				if k >= n {
					break
				}
				v := float64(readInt24(buf, dataOff+k*3, true))
				name := order[c]
				channels[name] = append(channels[name], v)
				k++
			}
		}
		res.Blocks = append(res.Blocks, LegacyBlock{
			Fs: fs, Nch: nch, Nscan: nscan, Boxnum: boxnum, Datetime: dt,
			ChannelOrder: order, Channels: channels,
		})
		off = dataOff + total*3
		if n < total {
			break
		}
	}
	return res, nil
}

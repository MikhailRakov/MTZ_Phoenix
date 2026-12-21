package impedance

import (
	"strconv"
	"strings"
)

// BCMGain — калибровочные константы платы BCM.
type BCMGain struct {
	Main   float64
	Preamp float64
}

var bcmGains = map[string]BCMGain{
	"BCM03": {16, 4},
	"BCM06": {6, 1},
	"BCM05": {8, 2},
}

// AttenuatorRatio — отношение делителя аттенюатора BCM06 (включается битом confFp[4]&1).
const AttenuatorRatio = 523.0 / 5223.0

// NativeGains — усиления канала нового поколения по заголовку.
type NativeGains struct {
	ChannelType    string  `json:"channelType"`
	Board          string  `json:"board"`
	MainGain       float64 `json:"mainGain"`
	PreampGain     float64 `json:"preampGain"`
	AttenuatorGain float64 `json:"attenuatorGain"`
	IntrinsicGain  float64 `json:"intrinsicGain"`
	TotalGain      float64 `json:"totalGain"`
}

// NativeGainsFor вычисляет усиления по заголовку (аналог nativeGains в JS).
func NativeGainsFor(h NativeHeader) NativeGains {
	hwv := strings.ToUpper(strings.TrimSpace(h.ChHwv))
	b0, b1, b4 := h.ConfFp[0], h.ConfFp[1], h.ConfFp[4]

	board := ""
	for k := range bcmGains {
		if strings.HasPrefix(hwv, k) {
			board = k
			break
		}
	}
	// детерминированный выбор: если несколько ключей — берём по порядку
	if board == "" {
		for _, k := range []string{"BCM03", "BCM06", "BCM05"} {
			if strings.HasPrefix(hwv, k) {
				board = k
				break
			}
		}
	}
	isE := (b1 & 0x08) != 0
	channelType := "H"
	if isE {
		channelType = "E"
	}
	mainGain, preampGain := 1.0, 1.0
	if isE && board != "" {
		g := bcmGains[board]
		mainGain, preampGain = g.Main, g.Preamp
	}
	attenuatorGain := 1.0
	if isE && (b4&0x01) != 0 {
		attenuatorGain = AttenuatorRatio
	}
	intrinsicGain := 1.0
	if isE {
		if (b0 & 0x01) != 0 {
			intrinsicGain = 0.5
		}
	}
	return NativeGains{
		ChannelType:    channelType,
		Board:          board,
		MainGain:       mainGain,
		PreampGain:     preampGain,
		AttenuatorGain: attenuatorGain,
		IntrinsicGain:  intrinsicGain,
		TotalGain:      mainGain * preampGain * attenuatorGain * intrinsicGain,
	}
}

// NativeSampleToVolts — вольт на отсчёт для канала нового поколения:
// (диапазон АЦП / 2) / (суммарное усиление) / 2^31.
func NativeSampleToVolts(h NativeHeader, rangePlusMinus float64) float64 {
	g := NativeGainsFor(h)
	if rangePlusMinus == 0 {
		rangePlusMinus = 5
	}
	return rangePlusMinus / g.TotalGain / 2147483648.0 // 2^31
}

// ChannelScale — масштаб канала в физические единицы.
type ChannelScale struct {
	Unit   string
	Factor float64
}

// LegacyChannelScale — масштаб legacy-канала по меткам TBL.
//
// E: ts * FSCV / 2^23 * 1000 / EGN / EXLN * 1000  -> [mV/km]
// H: ts * FSCV / 2^23 * 1000 / HGN / HATT / HNOM -> [nT]
//
// Возвращает nil, если не хватает меток.
func LegacyChannelScale(tags map[string]any, channel string) *ChannelScale {
	fscv, ok := tagFloat(tags, "FSCV")
	if !ok {
		return nil
	}
	base := fscv / 8388608.0 * 1000 // 2^23

	if strings.HasPrefix(strings.ToLower(channel), "e") {
		egn, ok1 := tagFloat(tags, "EGN")
		exln, ok2 := tagFloat(tags, "EXLN")
		if !ok1 || !ok2 || egn == 0 || exln == 0 {
			return nil
		}
		return &ChannelScale{Unit: "mV/km", Factor: base / egn / exln * 1000}
	}
	hgn, ok1 := tagFloat(tags, "HGN")
	hatt, ok2 := tagFloat(tags, "HATT")
	hnom, ok3 := tagFloat(tags, "HNOM")
	if !ok1 || !ok2 || !ok3 || hgn == 0 || hatt == 0 || hnom == 0 {
		return nil
	}
	return &ChannelScale{Unit: "nT", Factor: base / hgn / hatt / hnom}
}

func tagFloat(tags map[string]any, key string) (float64, bool) {
	if tags == nil {
		return 0, false
	}
	v, ok := tags[key]
	if !ok {
		return 0, false
	}
	switch t := v.(type) {
	case float64:
		return t, true
	case float32:
		return float64(t), true
	case int:
		return float64(t), true
	case int64:
		return float64(t), true
	case uint32:
		return float64(t), true
	case uint64:
		return float64(t), true
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(t), 64); err == nil {
			return f, true
		}
	}
	return 0, false
}

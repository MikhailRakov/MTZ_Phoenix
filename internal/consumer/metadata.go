package consumer

import (
	"encoding/json"
	"fmt"
	"strings"

	"mtz_phoenix/internal/impedance"
	"mtz_phoenix/internal/impjob"
)

// stationMetadata поддерживает формат station_metadata.json, который
// отправляет текущий браузер MTZ_S. Дополнительно принимаем массив
// coordinate_overrides на случай пакетной загрузки нескольких станций.
type stationMetadata struct {
	StationID           string                             `json:"stationId"`
	StationIDSnake      string                             `json:"station_id"`
	Latitude            *float64                           `json:"latitude"`
	Longitude           *float64                           `json:"longitude"`
	Elevation           *float64                           `json:"elevation"`
	Declination         *float64                           `json:"declination"`
	CoordinateOverrides map[string]impedance.CoordOverride `json:"coordinate_overrides"`
}

// applyMetadata переносит отредактированные в форме координаты в
// Params.CoordinateOverrides. Остальные поля метаданных пока информационные:
// DSP берёт длины диполей и датчики из .TBL.
func applyMetadata(params impjob.Params, raw []byte) (impjob.Params, []string, error) {
	var meta stationMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return params, nil, fmt.Errorf("%w: некорректный station_metadata.json: %v", impjob.ErrPermanent, err)
	}

	if len(meta.CoordinateOverrides) == 0 &&
		meta.Latitude == nil && meta.Longitude == nil &&
		meta.Elevation == nil && meta.Declination == nil {
		return params, nil, nil
	}

	if params.CoordinateOverrides == nil {
		params.CoordinateOverrides = map[string]impedance.CoordOverride{}
	} else {
		copied := make(map[string]impedance.CoordOverride, len(params.CoordinateOverrides)+len(meta.CoordinateOverrides)+1)
		for id, co := range params.CoordinateOverrides {
			copied[id] = co
		}
		params.CoordinateOverrides = copied
	}

	for id, co := range meta.CoordinateOverrides {
		key := strings.ToUpper(strings.TrimSpace(id))
		if key == "" {
			continue
		}
		params.CoordinateOverrides[key] = mergeCoordinateOverride(params.CoordinateOverrides[key], co)
	}

	stationID := strings.TrimSpace(meta.StationID)
	if stationID == "" {
		stationID = strings.TrimSpace(meta.StationIDSnake)
	}
	if stationID == "" || stationID == "—" {
		return params, []string{"metadata не содержит stationId; правки координат не применены"}, nil
	}

	key := strings.ToUpper(stationID)
	override := mergeCoordinateOverride(params.CoordinateOverrides[key], impedance.CoordOverride{
		Latitude:    meta.Latitude,
		Longitude:   meta.Longitude,
		Elevation:   meta.Elevation,
		Declination: meta.Declination,
	})
	params.CoordinateOverrides[key] = override
	return params, nil, nil
}

func mergeCoordinateOverride(base, patch impedance.CoordOverride) impedance.CoordOverride {
	out := base
	if patch.Latitude != nil {
		out.Latitude = patch.Latitude
	}
	if patch.Longitude != nil {
		out.Longitude = patch.Longitude
	}
	if patch.Elevation != nil {
		out.Elevation = patch.Elevation
	}
	if patch.Declination != nil {
		out.Declination = patch.Declination
	}
	return out
}

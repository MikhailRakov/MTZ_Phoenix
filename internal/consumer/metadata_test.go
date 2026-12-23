package consumer

import (
	"errors"
	"testing"

	"mtz_phoenix/internal/impedance"
	"mtz_phoenix/internal/impjob"
)

func TestApplyMetadata(t *testing.T) {
	existingLon := 30.0
	base := impjob.Params{
		CoordinateOverrides: map[string]impedance.CoordOverride{
			"1332813A": {Longitude: &existingLon},
			"OTHER":    {},
		},
	}
	raw := []byte(`{
		"stationId":"1332813a",
		"latitude":55.25,
		"longitude":37.5,
		"elevation":120.5,
		"declination":12.5,
		"coordinate_overrides":{
			"second":{"latitude":54.1,"longitude":38.2}
		}
	}`)

	got, warnings, err := applyMetadata(base, raw)
	if err != nil {
		t.Fatalf("applyMetadata: %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("неожиданные warnings: %v", warnings)
	}

	station := got.CoordinateOverrides["1332813A"]
	if station.Latitude == nil || *station.Latitude != 55.25 {
		t.Fatalf("широта станции не применена: %+v", station)
	}
	if station.Longitude == nil || *station.Longitude != 37.5 {
		t.Fatalf("долгота станции не применена: %+v", station)
	}
	if station.Elevation == nil || *station.Elevation != 120.5 {
		t.Fatalf("высота станции не применена: %+v", station)
	}
	if station.Declination == nil || *station.Declination != 12.5 {
		t.Fatalf("склонение станции не применено: %+v", station)
	}
	if _, ok := got.CoordinateOverrides["OTHER"]; !ok {
		t.Fatal("существующие overrides потеряны")
	}
	second := got.CoordinateOverrides["SECOND"]
	if second.Latitude == nil || *second.Latitude != 54.1 || second.Longitude == nil || *second.Longitude != 38.2 {
		t.Fatalf("coordinate_overrides не применены: %+v", second)
	}
	if _, ok := got.CoordinateOverrides["1332813a"]; ok {
		t.Fatal("ключ оверрайда должен быть нормализован")
	}
}

func TestApplyMetadataWarningsAndErrors(t *testing.T) {
	params := impjob.Params{}

	got, warnings, err := applyMetadata(params, []byte(`{"latitude":55.1,"longitude":37.1}`))
	if err != nil {
		t.Fatalf("metadata без stationId не является ошибкой: %v", err)
	}
	if len(warnings) != 1 {
		t.Fatalf("ожидалось одно предупреждение, получено %v", warnings)
	}
	if len(got.CoordinateOverrides) != 0 {
		t.Fatalf("без stationId координаты не должны применяться: %+v", got.CoordinateOverrides)
	}

	if _, _, err := applyMetadata(params, []byte(`{"stationId":`)); !errors.Is(err, impjob.ErrPermanent) {
		t.Fatalf("битый metadata JSON должен быть permanent, получено %v", err)
	}
}

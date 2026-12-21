package impedance

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mtz_phoenix/internal/phoenix"
)

// realD7Path — путь к реальным данным Phoenix (каталог d7 репозитория MTZ_S).
// Тест пропускается, если данных нет (например, в CI без соседнего репозитория).
func realD7Path(t *testing.T) string {
	t.Helper()
	root := filepath.Join("..", "..", "..", "MTZ_S", "MT_data_C_flash", "d", "d7")
	if _, err := os.Stat(root); err != nil {
		t.Skipf("реальные данные Phoenix недоступны: %v", err)
	}
	return root
}

// TestGeneratePhoenixProfilesDatRealData — сквозная проверка на реальном каталоге d7:
// разбор архива → спектры → Profiles.dat (33 периода × 3 станции × 4 компоненты = 404 строки).
func TestGeneratePhoenixProfilesDatRealData(t *testing.T) {
	root := realD7Path(t)
	entries, err := phoenix.ExpandDirectory(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("пустой каталог d7")
	}
	parsed := ParsePhoenixArchive(entries)
	if len(parsed.Stations) != 4 {
		t.Fatalf("станций: %d, ожидалось 4", len(parsed.Stations))
	}
	start := time.Now()
	res := GeneratePhoenixProfilesDat(parsed, GenerateOpts{})
	t.Logf("генерация: %s, станций использовано %d, пропущено %d, %d байт",
		time.Since(start), len(res.Used), len(res.Skipped), len(res.Text))
	if len(res.Used) != 3 {
		t.Fatalf("использовано станций: %d, ожидалось 3 (%v)", len(res.Used), res.Used)
	}
	// 1332812D без TBL — должен быть в skipped с причиной.
	foundNoCoords := false
	for _, sk := range res.Skipped {
		if sk.ID == "1332812D" {
			foundNoCoords = true
		}
	}
	if !foundNoCoords {
		t.Errorf("1332812D должен быть пропущен (нет TBL/координат): %+v", res.Skipped)
	}
	lines := strings.Split(strings.TrimRight(res.Text, "\n"), "\n")
	rows := 0
	for _, l := range lines {
		if len(l) > 0 && l[0] != '#' && l[0] != '>' {
			rows++
		}
	}
	if rows != 396 {
		t.Errorf("строк данных: %d, ожидалось 396", rows)
	}
	for _, comp := range []string{" ZXX ", " ZXY ", " ZYX ", " ZYY "} {
		if !strings.Contains(res.Text, comp) {
			t.Errorf("нет компоненты %q в Profiles.dat", comp)
		}
	}
}

// TestParsePhoenixArchiveRealData — проверка группировки файлов по станциям.
func TestParsePhoenixArchiveRealData(t *testing.T) {
	root := realD7Path(t)
	entries, err := phoenix.ExpandDirectory(root)
	if err != nil {
		t.Fatal(err)
	}
	parsed := ParsePhoenixArchive(entries)
	ids := map[string]int{}
	for _, st := range parsed.Stations {
		ids[st.ID] = len(st.Streams) + len(st.StreamsFailed)
	}
	for _, want := range []string{"1332812D", "1332813A", "1332813B", "1332814A"} {
		if _, ok := ids[want]; !ok {
			t.Errorf("нет станции %s (есть %v)", want, ids)
		}
	}
	// TBL есть у всех, кроме D.
	for _, st := range parsed.Stations {
		if st.ID == "1332812D" && st.HasTbl {
			t.Errorf("у 1332812D не должно быть TBL")
		}
		if st.ID != "1332812D" && !st.HasTbl {
			t.Errorf("у %s должен быть TBL", st.ID)
		}
	}
}

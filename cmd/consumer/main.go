// cmd/consumer — консьюмер Phoenix, превращающий сырые данные Phoenix в
// Profiles.dat.
//
// Консьюмер работает автономно: берёт вход (каталог/архив/файл Phoenix или
// s3://bucket/key), прогоняет DSP-конвейер (временные ряды → тензор импеданса)
// и записывает готовый Profiles.dat. Очередь RabbitMQ и API для этого не нужны.
//
// Примеры:
//
//	consumer -input ./d7 -output Profiles.dat
//	consumer -input ./d7.zip
//	consumer -input s3://bucket/raw/station.zip -output /tmp/Profiles.dat
//
// Параметры (как в сообщении очереди): -stations, -segment-length, -overlap,
// -rotation, -header, -params params.json (JSON структуры impjob.Params).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mtz_phoenix/internal/impjob"
	"mtz_phoenix/internal/s3client"
	"mtz_phoenix/pkg/logging"
)

// stringList — флаг, который можно указывать несколько раз или списком через запятую.
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error {
	for _, p := range strings.Split(v, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			*s = append(*s, p)
		}
	}
	return nil
}

func main() {
	logger := logging.Setup()

	var inputs stringList
	flag.Var(&inputs, "input", "вход Phoenix: каталог, zip/tar-архив, файл .TBL/.TSn или s3://bucket/key (можно несколько раз / через запятую)")

	output := flag.String("output", "", "куда записать Profiles.dat (файл; для нескольких входов — каталог). По умолчанию рядом с входом")
	paramsFile := flag.String("params", "", "JSON-файл параметров (структура impjob.Params)")
	stations := flag.String("stations", "", "фильтр станций по коду через запятую")
	segmentLength := flag.Int("segment-length", 0, "размер окна FFT (степень двойки ≥ 16; 0 — авто)")
	overlap := flag.Float64("overlap", -1, "перекрытие окон [0, 0.95] (по умолчанию 0.5)")
	rotation := flag.Float64("rotation", 0, "поворот осей [−360, 360]")
	header := flag.String("header", "", "заголовок в шапке Profiles.dat")
	flag.Parse()

	if len(inputs) == 0 {
		if env := os.Getenv("PHOENIX_INPUT"); env != "" {
			inputs = append(inputs, splitList(env)...)
		}
	}
	if len(inputs) == 0 {
		inputs = append(inputs, splitList(os.Getenv("PHOENIX_INPUTS"))...)
	}
	if len(inputs) == 0 {
		fmt.Fprintln(os.Stderr, "consumer: не задан вход: укажите -input (каталог/архив/файл Phoenix или s3://bucket/key) либо переменную PHOENIX_INPUT")
		os.Exit(2)
	}
	out := *output
	if out == "" {
		out = os.Getenv("PHOENIX_OUTPUT")
	}

	params := impjob.Params{}
	if *paramsFile != "" {
		data, err := os.ReadFile(*paramsFile)
		if err != nil {
			logger.Fatalf("consumer: чтение параметров %s: %v", *paramsFile, err)
		}
		if err := json.Unmarshal(data, &params); err != nil {
			logger.Fatalf("consumer: разбор параметров %s: %v", *paramsFile, err)
		}
	}
	if *stations != "" {
		params.Stations = splitList(*stations)
	}
	if *segmentLength > 0 {
		params.SegmentLength = *segmentLength
	}
	if *overlap >= 0 {
		v := *overlap
		params.Overlap = &v
	}
	if *rotation != 0 {
		params.Rotation = *rotation
	}
	if *header != "" {
		params.Header = *header
	}
	if err := params.Validate(); err != nil {
		logger.Fatalf("consumer: параметры: %v", err)
	}

	proc := impjob.NewProcessor(nil, logger)
	proc.Scale = impjob.DefaultImpedanceScale
	// Входные данные: s3://bucket/key → S3 (те же AWS_* переменные, что в MTZ_S),
	// иначе локальный путь / file://.
	proc.Source = impjob.NewInputSource(s3client.Config{
		Endpoint: os.Getenv("AWS_S3_ENDPOINT"), Region: os.Getenv("AWS_S3_REGION"),
		Bucket: os.Getenv("AWS_S3_BUCKET_NAME"), AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"), UsePathStyle: boolEnv("AWS_S3_PATH_STYLE"),
	})

	// Несколько входов: -output должен быть каталогом (или не задан).
	outIsFile := len(inputs) == 1
	if len(inputs) > 1 {
		if out != "" {
			if st, err := os.Stat(out); err == nil && !st.IsDir() {
				logger.Fatalf("consumer: для нескольких входов -output должен быть каталогом (получен файл %s)", out)
			}
		}
	}

	rc := 0
	for _, in := range inputs {
		start := time.Now()
		res, err := proc.Convert(context.Background(), in, params)
		if err != nil {
			logger.Errorf("consumer: %s: %v", in, err)
			rc = 1
			continue
		}
		dst := outputPath(out, in, outIsFile)
		if err := writeProfilesDat(dst, res.ProfilesDat); err != nil {
			logger.Errorf("consumer: %s: запись %s: %v", in, dst, err)
			rc = 1
			continue
		}
		logger.Infof("consumer: %s → %s: станций %d, периодов %d, строк %d, %d байт (%.1f с)",
			in, dst, len(res.Used), res.Header.PeriodsCount, res.Header.Rows, len(res.ProfilesDat), time.Since(start).Seconds())
		if len(res.Used) > 0 {
			logger.Infof("consumer: станции: %s", strings.Join(res.Used, ", "))
		}
		for _, s := range res.Skipped {
			logger.Warnf("consumer: пропущена станция %s: %s", s.ID, s.Reason)
		}
	}
	os.Exit(rc)
}

// outputPath выбирает путь файла Profiles.dat для входа in.
func outputPath(out, in string, outIsFile bool) string {
	if out != "" {
		if outIsFile {
			return out
		}
		base := phoenixBaseName(in)
		if base == "" {
			base = "Profiles"
		}
		return filepath.Join(out, base+".Profiles.dat")
	}
	if outIsFile {
		// Рядом с входом: для каталога/архива/файла — <dir входа>/Profiles.dat
		// либо <dir входа>/<имя>.Profiles.dat, чтобы не перезаписать соседний вход.
		if strings.HasPrefix(in, "s3://") {
			return "Profiles.dat"
		}
		p := strings.TrimPrefix(in, "file://")
		if st, err := os.Stat(p); err == nil && st.IsDir() {
			return filepath.Join(p, "Profiles.dat")
		}
		dir := filepath.Dir(p)
		base := strings.TrimSuffix(filepath.Base(p), filepath.Ext(p))
		return filepath.Join(dir, base+".Profiles.dat")
	}
	return filepath.Join(out, phoenixBaseName(in)+".Profiles.dat")
}

func phoenixBaseName(in string) string {
	if strings.HasPrefix(in, "s3://") {
		in = strings.TrimRight(in, "/")
		return filepath.Base(in)
	}
	p := strings.TrimPrefix(in, "file://")
	p = strings.TrimRight(p, "/")
	return filepath.Base(p)
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func boolEnv(key string) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	return v == "1" || v == "true"
}

// writeProfilesDat атомарно пишет файл Profiles.dat.
func writeProfilesDat(path, text string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".Profiles.dat.*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	if _, err := tmp.WriteString(text); err != nil {
		tmp.Close()
		os.Remove(name)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(name)
		return err
	}
	if err := os.Chmod(name, 0o644); err != nil {
		os.Remove(name)
		return err
	}
	return os.Rename(name, path)
}

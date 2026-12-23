package phoenix

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// Ограничения распаковки архивов (защита от zip-bomb / исчерпания памяти
// воркера). Суммарный размер ограничен и входным лимитом maxInputSize.
const (
	maxArchiveEntries   = 10000
	maxArchiveEntrySize = 256 << 20 // 256 MiB на одну запись
	maxArchiveTotalSize = 1 << 30   // 1 GiB суммарно после распаковки
)

// errArchiveLimit — превышен один из лимитов распаковки.
var errArchiveLimit = errors.New("превышен лимит распаковки архива")

// readLimitedEntry читает запись архива, не позволяя ей превысить limit байт.
func readLimitedEntry(r io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("%w: запись больше %d байт", errArchiveLimit, limit)
	}
	return b, nil
}

// ArchiveEntry — файл внутри контейнера (zip/tar) или одиночный файл.
type ArchiveEntry struct {
	Name  string
	Bytes []byte
}

// FsByExt — ожидаемая частота дискретизации по расширению .TSn.
var FsByExt = map[string]float64{".ts2": 24000, ".ts3": 2400, ".ts4": 150, ".ts5": 15}

var knownExtRE = regexp.MustCompile(`(?i)\.(tbl|ts[2345]|clc|clb|cle)$`)

// IsKnownPhoenixFile — файл с известным расширением Phoenix (.TBL/.TSn/.CLC/.CLB/.CLE).
func IsKnownPhoenixFile(name string) bool { return knownExtRE.MatchString(BaseName(name)) }

// BaseName — имя файла без каталогов (с унификацией '\' → '/').
func BaseName(name string) string {
	n := strings.ReplaceAll(name, "\\", "/")
	if i := strings.LastIndexByte(n, '/'); i >= 0 {
		return n[i+1:]
	}
	return n
}

// ExtOf — расширение файла в нижнем регистре вместе с точкой ("" если нет).
func ExtOf(name string) string {
	base := strings.ToLower(BaseName(name))
	i := strings.LastIndexByte(base, '.')
	if i < 0 {
		return ""
	}
	// фронтенд берёт только допустимые символы: /\.[a-z0-9_]+$/
	ext := base[i:]
	for _, c := range ext[1:] {
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
			return ""
		}
	}
	if len(ext) < 2 {
		return ""
	}
	return ext
}

// looksLikeZip/looksLikeTar — определение контейнера по сигнатуре (когда имя без расширения).
func looksLikeZip(b []byte) bool {
	return len(b) >= 4 && b[0] == 'P' && b[1] == 'K' && (b[2] == 3 || b[2] == 5 || b[2] == 7)
}

func looksLikeTar(b []byte) bool {
	return len(b) >= 512 && string(b[257:262]) == "ustar"
}

// IsContainer — имя или содержимое выглядит как zip/tar-контейнер.
func IsContainer(name string, data []byte) bool {
	low := strings.ToLower(name)
	if strings.HasSuffix(low, ".zip") || strings.HasSuffix(low, ".tar") {
		return true
	}
	return looksLikeZip(data) || looksLikeTar(data)
}

// ExpandArchive разворачивает zip/tar-контейнер в плоский список файлов.
// Одиночный файл возвращается как единственная запись {Name: name, Bytes: data}.
// (JS-версия walkZipNative умеет zip без EOCD — здесь archive/zip; потоковые архивы
// без центрального реестра не поддерживаются: для них лучше tar или пересобрать архив.)
func ExpandArchive(name string, data []byte) ([]ArchiveEntry, error) {
	low := strings.ToLower(name)
	isZip := strings.HasSuffix(low, ".zip") || looksLikeZip(data)
	isTar := strings.HasSuffix(low, ".tar") || looksLikeTar(data)
	switch {
	case isZip:
		zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return nil, fmt.Errorf("архив zip не читается: %w", err)
		}
		if len(zr.File) > maxArchiveEntries {
			return nil, fmt.Errorf("%w: архив содержит слишком много файлов (%d, лимит %d)", errArchiveLimit, len(zr.File), maxArchiveEntries)
		}
		out := make([]ArchiveEntry, 0, len(zr.File))
		var total int64
		for _, f := range zr.File {
			if f.FileInfo().IsDir() {
				continue
			}
			if f.UncompressedSize64 > uint64(maxArchiveEntrySize) {
				return nil, fmt.Errorf("%w: файл %q в архиве слишком большой (%d байт, лимит %d)", errArchiveLimit, f.Name, f.UncompressedSize64, int64(maxArchiveEntrySize))
			}
			rc, err := f.Open()
			if err != nil {
				continue
			}
			b, err := readLimitedEntry(rc, maxArchiveEntrySize)
			_ = rc.Close()
			if err != nil {
				if errors.Is(err, errArchiveLimit) {
					return nil, fmt.Errorf("%w: файл %q", err, f.Name)
				}
				continue
			}
			total += int64(len(b))
			if total > maxArchiveTotalSize {
				return nil, fmt.Errorf("%w: суммарный размер больше %d байт", errArchiveLimit, int64(maxArchiveTotalSize))
			}
			out = append(out, ArchiveEntry{Name: f.Name, Bytes: b})
		}
		return out, nil
	case isTar:
		tr := tar.NewReader(bytes.NewReader(data))
		var out []ArchiveEntry
		var total int64
		for {
			hdr, err := tr.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("архив tar не читается: %w", err)
			}
			if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeRegA {
				continue
			}
			if len(out) >= maxArchiveEntries {
				return nil, fmt.Errorf("%w: архив содержит слишком много файлов (лимит %d)", errArchiveLimit, maxArchiveEntries)
			}
			if hdr.Size > maxArchiveEntrySize {
				return nil, fmt.Errorf("%w: файл %q в архиве слишком большой (%d байт, лимит %d)", errArchiveLimit, hdr.Name, hdr.Size, int64(maxArchiveEntrySize))
			}
			b, err := readLimitedEntry(tr, maxArchiveEntrySize)
			if err != nil {
				if errors.Is(err, errArchiveLimit) {
					return nil, fmt.Errorf("%w: файл %q", err, hdr.Name)
				}
				continue
			}
			total += int64(len(b))
			if total > maxArchiveTotalSize {
				return nil, fmt.Errorf("%w: суммарный размер больше %d байт", errArchiveLimit, int64(maxArchiveTotalSize))
			}
			out = append(out, ArchiveEntry{Name: hdr.Name, Bytes: b})
		}
		return out, nil
	default:
		return []ArchiveEntry{{Name: name, Bytes: data}}, nil
	}
}

// ExpandDirectory рекурсивно читает каталог в плоский список файлов (относительные имена).
func ExpandDirectory(root string) ([]ArchiveEntry, error) {
	var out []ArchiveEntry
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil {
			rel = filepath.Base(path)
		}
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		out = append(out, ArchiveEntry{Name: filepath.ToSlash(rel), Bytes: b})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ZipEntries упаковывает список файлов в zip-архив в памяти (для передачи
// каталога как input_path через LocalInputSource).
func ZipEntries(entries []ArchiveEntry) ([]byte, error) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, e := range entries {
		w, err := zw.Create(e.Name)
		if err != nil {
			return nil, err
		}
		if _, err := w.Write(e.Bytes); err != nil {
			return nil, err
		}
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

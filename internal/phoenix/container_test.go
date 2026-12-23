package phoenix

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func TestExpandArchiveRejectsTooManyZipEntries(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for i := 0; i <= maxArchiveEntries; i++ {
		w, err := zw.Create(fmt.Sprintf("file_%d.dat", i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}

	_, err := ExpandArchive("big.zip", buf.Bytes())
	if !errors.Is(err, errArchiveLimit) {
		t.Fatalf("expected archive limit error, got %v", err)
	}
}

func TestExpandArchiveRejectsOversizedTarEntry(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	hdr := &tar.Header{
		Name: "huge.TS2",
		Mode: 0o644,
		Size: maxArchiveEntrySize + 1,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatal(err)
	}
	// Тело не пишем: проверка размера должна сработать по заголовку.
	_ = tw.Close()

	_, err := ExpandArchive("big.tar", buf.Bytes())
	if !errors.Is(err, errArchiveLimit) {
		t.Fatalf("expected archive limit error, got %v", err)
	}
}

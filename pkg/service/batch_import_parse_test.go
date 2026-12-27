// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package service

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

func TestBatchService_Import_CSV_HeaderOnly(t *testing.T) {
	host := &mockHost{}
	svc := NewBatchService(host, 1)

	// CSV with only header row and no data.
	csvData := "key,value\n"

	result, err := parseAndImportOf(t, svc).parseAndImport(context.Background(), []byte(csvData), ImportOptions{
		Format:     "csv",
		KeyField:   "key",
		ValueMode:  "field",
		ValueField: "value",
		SkipHeader: true,
	})
	if err != nil {
		t.Fatalf("Import CSV header-only: %v", err)
	}
	if result != nil && result.Total != 0 {
		t.Fatalf("expected 0 total rows, got %d", result.Total)
	}
}

func TestBatchService_Import_JSON_EmptyArray(t *testing.T) {
	host := &mockHost{}
	svc := NewBatchService(host, 1)

	// Empty JSON array.
	result, err := parseAndImportOf(t, svc).parseAndImport(context.Background(), []byte("[]"), ImportOptions{
		Format:     "json",
		KeyField:   "key",
		ValueMode:  "field",
		ValueField: "value",
	})
	if err != nil {
		t.Fatalf("Import empty JSON: %v", err)
	}
	_ = result
}

func TestImportSessionHasPrefix_MatchesDecodedInternalID(t *testing.T) {
	externalID := encodeSessionID("acme/imports/session-1")
	if !ImportSessionHasPrefix(externalID, "acme/imports/") {
		t.Fatal("ImportSessionHasPrefix = false, want true for a matching prefix")
	}
	if ImportSessionHasPrefix(externalID, "globex/imports/") {
		t.Fatal("ImportSessionHasPrefix = true, want false for a non-matching prefix")
	}
}

func TestImportSessionHasPrefix_UndecodableIDReturnsFalse(t *testing.T) {
	if ImportSessionHasPrefix("not-valid-base64url!!", "acme/") {
		t.Fatal("ImportSessionHasPrefix = true for an undecodable session id, want false")
	}
}

func TestBatchService_Import_TransactionalAbort_OnMissingValue(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Value: 1}, nil
		},
	}
	svc := NewBatchService(host, 1)

	csvData := "id,name\n1,Alice\n"
	_, err := parseAndImportOf(t, svc).parseAndImport(context.Background(), []byte(csvData), ImportOptions{
		Format:        "csv",
		KeyField:      "id",
		ValueMode:     "field",
		ValueField:    "value", // missing
		SkipHeader:    true,
		Transactional: true,
	})
	if err == nil {
		t.Fatal("expected transactional abort error, got nil")
	}
}

func TestHasCSVExtension_True(t *testing.T) {
	cases := []string{"data.csv", "archive/file.CSV", "DATA.csv"}
	for _, name := range cases {
		if !hasCSVExtension(name) {
			t.Fatalf("expected hasCSVExtension(%q)=true", name)
		}
	}
}

func TestHasCSVExtension_False(t *testing.T) {
	cases := []string{"data.json", "file.txt", "", "no-extension"}
	for _, name := range cases {
		if hasCSVExtension(name) {
			t.Fatalf("expected hasCSVExtension(%q)=false", name)
		}
	}
}

func TestHasJSONExtension_True(t *testing.T) {
	cases := []string{"data.json", "archive/file.JSON", "DATA.json"}
	for _, name := range cases {
		if !hasJSONExtension(name) {
			t.Fatalf("expected hasJSONExtension(%q)=true", name)
		}
	}
}

func TestHasJSONExtension_False(t *testing.T) {
	cases := []string{"data.csv", "file.txt", "", "no-extension"}
	for _, name := range cases {
		if hasJSONExtension(name) {
			t.Fatalf("expected hasJSONExtension(%q)=false", name)
		}
	}
}

func TestParseYAML_SingleMap(t *testing.T) {
	data := []byte("key: value\nname: Alice")
	records, err := parseYAML(data)
	if err != nil {
		t.Fatalf("parseYAML single map: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
}

func TestParseYAML_Empty(t *testing.T) {
	records, err := parseYAML([]byte(""))
	if err != nil {
		t.Fatalf("parseYAML empty: %v", err)
	}
	if records != nil {
		t.Fatalf("expected nil for empty input, got %v", records)
	}
}

func TestParseYAML_NullDocument(t *testing.T) {
	// "~" is YAML null
	records, err := parseYAML([]byte("~"))
	if err != nil {
		t.Fatalf("parseYAML null doc: %v", err)
	}
	if records != nil {
		t.Fatalf("expected nil for null document, got %v", records)
	}
}

func TestParseZip_ValidCSVFile(t *testing.T) {
	// Build a zip in memory with one CSV file.
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	fw, err := zw.Create("data.csv")
	if err != nil {
		t.Fatalf("zip.Create: %v", err)
	}
	csvData := "k,v\nkey1,val1\nkey2,val2"
	if _, err = fw.Write([]byte(csvData)); err != nil {
		t.Fatalf("zip write: %v", err)
	}
	if err = zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}

	records, err := parseZip(buf.Bytes(), true, maxImportExpandedBytes)
	if err != nil {
		t.Fatalf("parseZip: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(records))
	}
}

func TestParseZip_WithDirectory(t *testing.T) {
	// Zip with a directory entry — should be skipped.
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	// Add directory entry.
	if _, err := zw.Create("dir/"); err != nil {
		t.Fatalf("zip.Create dir: %v", err)
	}
	// Add JSON file in directory.
	fw, err := zw.Create("dir/data.json")
	if err != nil {
		t.Fatalf("zip.Create file: %v", err)
	}
	jsonData := `[{"key":"k1","value":"v1"}]`
	if _, err = fw.Write([]byte(jsonData)); err != nil {
		t.Fatalf("zip write: %v", err)
	}
	if err = zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}

	records, err := parseZip(buf.Bytes(), false, maxImportExpandedBytes)
	if err != nil {
		t.Fatalf("parseZip: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
}

func TestParseZip_InvalidData(t *testing.T) {
	_, err := parseZip([]byte("not a zip"), false, maxImportExpandedBytes)
	if err == nil {
		t.Fatal("expected error for invalid zip, got nil")
	}
}

func TestParseTar_WithCSVFile(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)

	csvData := []byte("k,v\nkey1,val1")
	hdr := &tar.Header{
		Name:     "data.csv",
		Typeflag: tar.TypeReg,
		Size:     int64(len(csvData)),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatalf("tar.WriteHeader: %v", err)
	}
	if _, err := tw.Write(csvData); err != nil {
		t.Fatalf("tar write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}

	records, err := parseTar(bytes.NewReader(buf.Bytes()), true, maxImportExpandedBytes)
	if err != nil {
		t.Fatalf("parseTar: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
}

func TestParseTar_SkipsNonRegularFiles(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)

	// Add a directory entry.
	hdr := &tar.Header{
		Name:     "subdir/",
		Typeflag: tar.TypeDir,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatalf("tar.WriteHeader dir: %v", err)
	}

	// Add a regular file.
	jsonData := []byte(`[{"key":"k1","value":"v1"}]`)
	hdr2 := &tar.Header{
		Name:     "data.json",
		Typeflag: tar.TypeReg,
		Size:     int64(len(jsonData)),
	}
	if err := tw.WriteHeader(hdr2); err != nil {
		t.Fatalf("tar.WriteHeader file: %v", err)
	}
	if _, err := tw.Write(jsonData); err != nil {
		t.Fatalf("tar write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}

	records, err := parseTar(bytes.NewReader(buf.Bytes()), false, maxImportExpandedBytes)
	if err != nil {
		t.Fatalf("parseTar: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
}

func TestParseArchiveFile_UnknownExtension(t *testing.T) {
	records, err := parseArchiveFile("data.txt", []byte("some data"), false)
	if err != nil {
		t.Fatalf("parseArchiveFile unknown ext: %v", err)
	}
	if records != nil {
		t.Fatalf("expected nil for unknown extension, got %v", records)
	}
}

func TestParseArchiveFile_CSV(t *testing.T) {
	csvData := []byte("k,v\nkey1,val1")
	records, err := parseArchiveFile("export.csv", csvData, true)
	if err != nil {
		t.Fatalf("parseArchiveFile CSV: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
}

func TestParseArchiveFile_JSON(t *testing.T) {
	jsonData := []byte(`[{"key":"k1","value":"v1"}]`)
	records, err := parseArchiveFile("export.json", jsonData, false)
	if err != nil {
		t.Fatalf("parseArchiveFile JSON: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
}

func TestParseArchive_TarGz(t *testing.T) {
	// Build a tar.gz with one JSON file.
	var tarBuf bytes.Buffer
	tw := tar.NewWriter(&tarBuf)

	jsonData := []byte(`[{"key":"k1","value":"v1"}]`)
	hdr := &tar.Header{
		Name:     "data.json",
		Typeflag: tar.TypeReg,
		Size:     int64(len(jsonData)),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatalf("tar.WriteHeader: %v", err)
	}
	if _, err := tw.Write(jsonData); err != nil {
		t.Fatalf("tar write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}

	var gzBuf bytes.Buffer
	gzw := gzip.NewWriter(&gzBuf)
	if _, err := gzw.Write(tarBuf.Bytes()); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	records, err := parseArchive(gzBuf.Bytes(), false, maxImportExpandedBytes)
	if err != nil {
		t.Fatalf("parseArchive tar.gz: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
}

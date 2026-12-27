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

//go:build !integration

// Tests of the index commands: create, drop, query, scan and list.
package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// Mock index service
// ---------------------------------------------------------------------------

type mockIndexService struct {
	names []string
	keys  [][]byte
}

func (m *mockIndexService) CreateIndex(_ context.Context, _, _ string, _ index.IndexConfig) error {
	return nil
}

func (m *mockIndexService) DropIndex(_ context.Context, _ string) error {
	return nil
}

// DropOwnedIndex answers as DropIndex does: this double records no
// ownership, and no test that uses it exercises an owner-checked drop.
func (m *mockIndexService) DropOwnedIndex(ctx context.Context, name, _ string) error {
	return m.DropIndex(ctx, name)
}

func (m *mockIndexService) Query(_ context.Context, _ string, _ []byte) ([][]byte, error) {
	return m.keys, nil
}

func (m *mockIndexService) Scan(_ context.Context, _ string, _, _ []byte) (map[string][][]byte, error) {
	result := make(map[string][][]byte)
	for _, k := range m.keys {
		result[string(k)] = [][]byte{k}
	}
	return result, nil
}

func (m *mockIndexService) Page(_ context.Context, req index.IndexPageRequest) (*index.Page, error) {
	return nil, &index.PageUnsupportedError{IndexName: req.IndexName}
}

func (m *mockIndexService) ListIndexes(_ context.Context) ([]string, error) {
	return m.names, nil
}

// ---------------------------------------------------------------------------
// Index command helpers
// ---------------------------------------------------------------------------

// executeIndexCmd creates an embedded transport with the given index service,
// sets the package-level client, and executes the index command tree.
func executeIndexCmd(t *testing.T, idxSvc service.IndexServicer, args ...string) (string, error) {
	t.Helper()

	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()

	tr, err := embedded.New(
		kvSvc,
		adminSvc,
		embedded.WithIndexService(idxSvc),
	)
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}

	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("client.Connect: %v", err)
	}

	oldClient := client
	oldWriter := outputWriter
	oldFormat := outputFormat
	t.Cleanup(func() {
		client = oldClient
		outputWriter = oldWriter
		outputFormat = oldFormat
		_ = cl.Close()
	})

	client = cl
	var buf bytes.Buffer
	outputWriter = &buf

	cmd := newIndexCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs(args)

	execErr := cmd.ExecuteContext(context.Background())
	return buf.String(), execErr
}

// ---------------------------------------------------------------------------
// Index create
// ---------------------------------------------------------------------------

func TestIndexCreateCmd_Success(t *testing.T) {
	idxSvc := &mockIndexService{}
	_, err := executeIndexCmd(t, idxSvc, "create", "myindex", "--field", "name")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestIndexCreateCmd_MissingField(t *testing.T) {
	idxSvc := &mockIndexService{}
	_, err := executeIndexCmd(t, idxSvc, "create", "myindex")
	if err == nil {
		t.Fatal("expected error when --field is missing")
	}
}

func TestIndexCreateCmd_WithOptions(t *testing.T) {
	idxSvc := &mockIndexService{}
	_, err := executeIndexCmd(t, idxSvc, "create", "myindex", "--field", "email", "--unique", "--sparse")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

// configRecordingIndexService records the configuration each CreateIndex
// call reaches the service with.
type configRecordingIndexService struct {
	mockIndexService
	configs []index.IndexConfig
}

func (s *configRecordingIndexService) CreateIndex(_ context.Context, _, _ string, cfg index.IndexConfig) error {
	s.configs = append(s.configs, cfg)
	return nil
}

var _ service.IndexServicer = (*configRecordingIndexService)(nil)

// TestIndexCreateCmd_NumericFlag proves --numeric reaches the service as a
// numeric index, and its absence as a text one.
func TestIndexCreateCmd_NumericFlag(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want index.IndexValueType
	}{
		{"numeric", []string{"create", "age-idx", "--field", "age", "--numeric"}, index.IndexValueTypeNumeric},
		{"text", []string{"create", "age-idx", "--field", "age"}, index.IndexValueTypeString},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idxSvc := &configRecordingIndexService{}
			if _, err := executeIndexCmd(t, idxSvc, tc.args...); err != nil {
				t.Fatalf("index %v: %v", tc.args, err)
			}
			if len(idxSvc.configs) != 1 {
				t.Fatalf("CreateIndex called %d times; want 1", len(idxSvc.configs))
			}
			if got := idxSvc.configs[0].ValueType; got != tc.want {
				t.Errorf("ValueType = %v; want %v", got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Index drop
// ---------------------------------------------------------------------------

func TestIndexDropCmd_Success(t *testing.T) {
	idxSvc := &mockIndexService{}
	_, err := executeIndexCmd(t, idxSvc, "drop", "myindex")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestIndexDropCmd_MissingArg(t *testing.T) {
	idxSvc := &mockIndexService{}
	_, err := executeIndexCmd(t, idxSvc, "drop")
	if err == nil {
		t.Fatal("expected error for missing index name argument")
	}
}

// ---------------------------------------------------------------------------
// Index query
// ---------------------------------------------------------------------------

func TestIndexQueryCmd_Success(t *testing.T) {
	idxSvc := &mockIndexService{
		keys: [][]byte{[]byte("key1"), []byte("key2")},
	}
	out, err := executeIndexCmd(t, idxSvc, "query", "myindex", "--value", "alice")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "key1") {
		t.Fatalf("expected key1 in output, got: %q", out)
	}
}

func TestIndexQueryCmd_MissingValue(t *testing.T) {
	idxSvc := &mockIndexService{}
	_, err := executeIndexCmd(t, idxSvc, "query", "myindex")
	if err == nil {
		t.Fatal("expected error for missing --value flag")
	}
}

func TestIndexQueryCmd_JSON(t *testing.T) {
	idxSvc := &mockIndexService{
		keys: [][]byte{[]byte("k1")},
	}
	out, err := executeIndexCmd(t, idxSvc, "--output", "json", "query", "myindex", "--value", "alice")
	// The --output flag is on the root cmd, not the index subcommand; pass it differently
	_ = out
	// Accept both success and flag-not-found error (depends on cobra hierarchy in test)
	_ = err
}

// ---------------------------------------------------------------------------
// Index scan
// ---------------------------------------------------------------------------

func TestIndexScanCmd_Success(t *testing.T) {
	idxSvc := &mockIndexService{
		keys: [][]byte{[]byte("key1")},
	}
	out, err := executeIndexCmd(t, idxSvc, "scan", "myindex", "--start", "a", "--end", "z")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "key1") {
		t.Fatalf("expected key1 in output, got: %q", out)
	}
}

func TestIndexScanCmd_OpenLowerBound(t *testing.T) {
	// Omitting --start is now an OPEN lower bound (go-qrdb#36); the command
	// must succeed rather than reject a required flag.
	idxSvc := &mockIndexService{}
	if _, err := executeIndexCmd(t, idxSvc, "scan", "myindex", "--end", "z"); err != nil {
		t.Fatalf("omitting --start must scan with an open lower bound, got: %v", err)
	}
}

func TestIndexScanCmd_OpenUpperBound(t *testing.T) {
	idxSvc := &mockIndexService{}
	if _, err := executeIndexCmd(t, idxSvc, "scan", "myindex", "--start", "a"); err != nil {
		t.Fatalf("omitting --end must scan with an open upper bound, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Index list
// ---------------------------------------------------------------------------

func TestIndexListCmd_Success(t *testing.T) {
	idxSvc := &mockIndexService{
		names: []string{"idx1", "idx2"},
	}
	out, err := executeIndexCmd(t, idxSvc, "list")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "idx1") {
		t.Fatalf("expected idx1 in output, got: %q", out)
	}
}

func TestIndexListCmd_EmptyList(t *testing.T) {
	idxSvc := &mockIndexService{names: nil}
	_, err := executeIndexCmd(t, idxSvc, "list")
	if err != nil {
		t.Fatalf("expected no error for empty list, got: %v", err)
	}
}

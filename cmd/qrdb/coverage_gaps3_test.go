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

//go:build qrdb_embedded && !integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ===========================================================================
// ClearSavedConfig — covers the os.Remove error branch (66.7%)
// ===========================================================================

// TestClearSavedConfig_RemoveError triggers the path where os.Remove fails
// with an error other than "not exist" (directory planted at file path).
func TestClearSavedConfig_RemoveError(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	path, err := esb.configPath()
	if err != nil {
		t.Fatalf("configPath: %v", err)
	}

	// Plant a non-empty directory where the config file should be.
	// os.Remove on an empty directory succeeds on Linux, so we must add a
	// child file to make the directory non-empty, causing ENOTEMPTY.
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(path, "block"), []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile block: %v", err)
	}

	removeErr := esb.ClearSavedConfig()
	if removeErr == nil {
		t.Fatal("expected error when config path is a non-empty directory")
	}
	var cse *ConfigSaveError
	if !errors.As(removeErr, &cse) {
		t.Fatalf("expected ConfigSaveError, got %T: %v", removeErr, removeErr)
	}
}

// ===========================================================================
// saveConfig — covers the os.WriteFile error branch (70%)
// ===========================================================================

// TestSaveConfig_WriteError triggers the path where os.WriteFile fails
// because the config path is occupied by a directory.
func TestSaveConfig_WriteError(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	path, err := esb.configPath()
	if err != nil {
		t.Fatalf("configPath: %v", err)
	}
	// Plant a directory at the file path.
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatalf("MkdirAll to block write: %v", err)
	}

	cfg := &EmbeddedConfig{StorageBackend: "memory"}
	saveErr := esb.saveConfig(cfg)
	if saveErr == nil {
		t.Fatal("expected error when config file path is a directory")
	}
	var cse *ConfigSaveError
	if !errors.As(saveErr, &cse) {
		t.Fatalf("expected ConfigSaveError, got %T: %v", saveErr, saveErr)
	}
}

// ===========================================================================
// configPath — covers the MkdirAll error branch (71.4%)
// ===========================================================================

// TestConfigPath_MkdirAllError exercises the branch where directory creation
// fails because a regular file blocks the intended parent path.
func TestConfigPath_MkdirAllError(t *testing.T) {
	// XDG_CONFIG_HOME pointed at a regular file makes MkdirAll("file/qrdb") fail.
	blockFile := filepath.Join(t.TempDir(), "block")
	if err := os.WriteFile(blockFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	t.Setenv("XDG_CONFIG_HOME", blockFile)

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	_, err := esb.configPath()
	if err == nil {
		t.Fatal("expected error when MkdirAll cannot create config directory")
	}
	var dde *DataDirCreateError
	if !errors.As(err, &dde) {
		t.Fatalf("expected DataDirCreateError, got %T: %v", err, err)
	}
}

// ===========================================================================
// buildClient (config.go) — covers error return branches (73.3%)
// ===========================================================================

// TestBuildClient_UnknownTransport verifies that an unsupported transport
// type returns a TransportError.
func TestBuildClient_UnknownTransport(t *testing.T) {
	ctx := context.Background()
	_, err := buildClient(ctx, "badtransport", "localhost:1234", "", "", "", "", 0)
	if err == nil {
		t.Fatal("expected error for unknown transport type")
	}
	var te *TransportError
	if !errors.As(err, &te) {
		t.Fatalf("expected TransportError, got %T: %v", err, err)
	}
	if !strings.Contains(err.Error(), "badtransport") {
		t.Fatalf("expected error to name the transport, got: %q", err.Error())
	}
}

// ===========================================================================
// newBarrierSealCmd — error path (80%)
// ===========================================================================

// TestBarrierSealCmd_ServiceError verifies that a service error from
// BarrierSeal is propagated.
func TestBarrierSealCmd_ServiceError(t *testing.T) {
	svc := &mockBarrierService{
		sealFn: func(_ context.Context) error {
			return errors.New("barrier: seal failed")
		},
	}
	root := newBarrierTestRoot(t, svc)
	// -y skips the destructive-action confirmation prompt so the call
	// reaches the service and surfaces its error.
	_, err := executeCommand(root, "barrier", "seal", "-y")
	if err == nil {
		t.Fatal("expected error from barrier seal when service fails")
	}
	if !strings.Contains(err.Error(), "seal failed") {
		t.Fatalf("expected 'seal failed' in error, got: %q", err.Error())
	}
}

// TestBarrierSealCmd_NoExtraArgs verifies that cobra.NoArgs rejects
// positional arguments.
func TestBarrierSealCmd_NoExtraArgs(t *testing.T) {
	root := newBarrierTestRoot(t, &mockBarrierService{})
	_, err := executeCommand(root, "barrier", "seal", "unexpected-arg")
	if err == nil {
		t.Fatal("expected error for unexpected positional argument")
	}
}

// ===========================================================================
// newBarrierRecoveryStatusCmd — JSON / YAML output paths (66.7%)
// ===========================================================================

// TestBarrierRecoveryStatusCmd_JSONOutput exercises the JSON output branch.
func TestBarrierRecoveryStatusCmd_JSONOutput(t *testing.T) {
	svc := &mockBarrierService{
		hasRecoveryKeysFn: func(_ context.Context) (bool, error) {
			return true, nil
		},
	}
	root := newBarrierTestRoot(t, svc)
	out, err := executeCommand(root, "--output", "json", "barrier", "recovery", "status")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// JSON output must be non-empty.
	if strings.TrimSpace(out) == "" {
		t.Errorf("expected non-empty JSON output")
	}
}

// TestBarrierRecoveryStatusCmd_YAMLOutput exercises the YAML output branch.
func TestBarrierRecoveryStatusCmd_YAMLOutput(t *testing.T) {
	svc := &mockBarrierService{
		hasRecoveryKeysFn: func(_ context.Context) (bool, error) {
			return false, nil
		},
	}
	root := newBarrierTestRoot(t, svc)
	_, err := executeCommand(root, "--output", "yaml", "barrier", "recovery", "status")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// ===========================================================================
// newIndexListCmd — JSON / YAML / error output paths (76.9%)
// ===========================================================================

// TestIndexListCmd_ServiceError verifies that a service error from IndexList
// is propagated.
func TestIndexListCmd_ServiceError(t *testing.T) {
	errSvc := &errorIndexListService{}
	_, err := executeIndexCmd(t, errSvc, "list")
	if err == nil {
		t.Fatal("expected error from index list when service fails")
	}
}

// TestIndexListCmd_YAMLOutput exercises the YAML output branch by setting
// the global outputFormat before executing the command.
func TestIndexListCmd_YAMLOutput(t *testing.T) {
	idxSvc := &mockIndexService{names: []string{"idx-a"}}
	oldFormat := outputFormat
	t.Cleanup(func() { outputFormat = oldFormat })
	outputFormat = "yaml"
	_, err := executeIndexCmd(t, idxSvc, "list")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// errorIndexListService returns errors from ListIndexes; all other
// methods delegate to the embedded mockIndexService.
type errorIndexListService struct {
	mockIndexService
}

func (e *errorIndexListService) ListIndexes(_ context.Context) ([]string, error) {
	return nil, errors.New("index: list failed")
}

func (e *errorIndexListService) CreateIndex(_ context.Context, _, _ string, _ index.IndexConfig) error {
	return nil
}

// ===========================================================================
// newBatchExecuteCmd — stdin read branch (77.4%)
// ===========================================================================

// TestBatchExecuteCmd_StdinInvalidJSON verifies malformed stdin JSON returns
// an error.
// TestBatchExecuteCmd_StdinSuccess exercises the stdin read path ("-").
func TestBatchExecuteCmd_StdinSuccess(t *testing.T) {
	root := newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(),
		embedded.WithBatchService(&mockBatchService{}))

	batchReq := transport.BatchRequest{
		Ops: []transport.Op{
			{Type: transport.OpPut, Key: []byte("k1"), Value: []byte("v1")},
		},
	}
	data, err := json.Marshal(batchReq)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	oldStdin := os.Stdin
	os.Stdin = r
	t.Cleanup(func() {
		os.Stdin = oldStdin
		_ = r.Close()
	})

	if _, writeErr := w.Write(data); writeErr != nil {
		t.Fatalf("write to pipe: %v", writeErr)
	}
	_ = w.Close()

	out, cmdErr := executeCommand(root, "batch", "execute", "--file", "-")
	if cmdErr != nil {
		t.Fatalf("expected no error from stdin batch, got: %v\noutput: %s", cmdErr, out)
	}
	if !strings.Contains(out, "succeeded=true") {
		t.Fatalf("expected succeeded=true in output, got: %q", out)
	}
}

// TestResolveDataDir_DefaultPath exercises the branch where cfg.DataDir is
// empty and the path is derived from os.UserConfigDir().
func TestResolveDataDir_DefaultPath(t *testing.T) {
	configHome := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", configHome)

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	got, err := esb.resolveDataDir(&EmbeddedConfig{DataDir: ""})
	if err != nil {
		t.Fatalf("resolveDataDir: %v", err)
	}
	if !strings.HasPrefix(got, configHome+string(filepath.Separator)) {
		t.Fatalf("expected data directory under %q, got %q", configHome, got)
	}
	if _, statErr := os.Stat(got); statErr != nil {
		t.Fatalf("expected returned directory to exist: %v", statErr)
	}
}

// TestResolveDataDir_ExplicitPath verifies that an explicit DataDir is used
// as-is after being created.
func TestResolveDataDir_ExplicitPath(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	explicit := filepath.Join(t.TempDir(), "explicit-data")
	got, err := esb.resolveDataDir(&EmbeddedConfig{DataDir: explicit})
	if err != nil {
		t.Fatalf("resolveDataDir: %v", err)
	}
	if got != explicit {
		t.Fatalf("expected %q, got %q", explicit, got)
	}
	if _, statErr := os.Stat(got); statErr != nil {
		t.Fatalf("expected explicit data dir to be created: %v", statErr)
	}
}

func TestBatchExecuteCmd_StdinInvalidJSON(t *testing.T) {
	root := newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(),
		embedded.WithBatchService(&mockBatchService{}))

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	oldStdin := os.Stdin
	os.Stdin = r
	t.Cleanup(func() {
		os.Stdin = oldStdin
		_ = r.Close()
	})

	if _, writeErr := w.Write([]byte("{invalid json")); writeErr != nil {
		t.Fatalf("write to pipe: %v", writeErr)
	}
	_ = w.Close()

	_, cmdErr := executeCommand(root, "batch", "execute", "--file", "-")
	if cmdErr == nil {
		t.Fatal("expected error from stdin batch with invalid JSON")
	}
}

// ===========================================================================
// newTxExecuteCmd — stdin read branch (78.1%)
// ===========================================================================

// TestTxExecuteCmd_StdinSuccess exercises the stdin read path ("-").
func TestTxExecuteCmd_StdinSuccess(t *testing.T) {
	root := newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(),
		embedded.WithTransactionService(&mockTransactionService{}))

	txReq := transport.TransactionRequest{
		SuccessOps: []transport.Op{
			{Type: transport.OpPut, Key: []byte("k"), Value: []byte("v")},
		},
	}
	data, _ := json.Marshal(txReq)

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	oldStdin := os.Stdin
	os.Stdin = r
	t.Cleanup(func() {
		os.Stdin = oldStdin
		_ = r.Close()
	})

	if _, writeErr := w.Write(data); writeErr != nil {
		t.Fatalf("write to pipe: %v", writeErr)
	}
	_ = w.Close()

	out, cmdErr := executeCommand(root, "tx", "execute", "--file", "-")
	if cmdErr != nil {
		t.Fatalf("expected no error from stdin tx, got: %v\noutput: %s", cmdErr, out)
	}
}

// TestTxExecuteCmd_StdinInvalidJSON verifies malformed stdin JSON returns
// an error.
func TestTxExecuteCmd_StdinInvalidJSON(t *testing.T) {
	root := newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(),
		embedded.WithTransactionService(&mockTransactionService{}))

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	oldStdin := os.Stdin
	os.Stdin = r
	t.Cleanup(func() {
		os.Stdin = oldStdin
		_ = r.Close()
	})

	if _, writeErr := w.Write([]byte("{bad json!!")); writeErr != nil {
		t.Fatalf("write to pipe: %v", writeErr)
	}
	_ = w.Close()

	if _, cmdErr := executeCommand(root, "tx", "execute", "--file", "-"); cmdErr == nil {
		t.Fatal("expected error from stdin tx with invalid JSON")
	}
}

// ===========================================================================
// loadConfig — unreadable config file
// ===========================================================================

// TestLoadConfig_ReadFileError exercises the path where the config path
// exists but cannot be read as a file. loadConfig must distinguish that from
// "no config saved yet": the first is a real fault the caller has to see, the
// second is the ordinary first-run case.
//
// The fault is a directory at the config path, which os.ReadFile rejects with
// ENOTDIR-class EISDIR for every uid. A mode-0000 file would not do: CI job
// containers run as root and read it successfully, which is why this test
// previously skipped itself there and covered nothing
// (testing-guidelines.md, Fault Injection).
func TestLoadConfig_ReadFileError(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	path, err := esb.configPath()
	if err != nil {
		t.Fatalf("configPath: %v", err)
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatalf("MkdirAll over the config path: %v", err)
	}

	_, loadErr := esb.loadConfig()
	if loadErr == nil {
		t.Fatal("expected error from loadConfig when the config path is unreadable")
	}
	var cle *ConfigLoadError
	if !errors.As(loadErr, &cle) {
		t.Fatalf("expected ConfigLoadError, got %T: %v", loadErr, loadErr)
	}
	var nsc *NoSavedConfigError
	if errors.As(loadErr, &nsc) {
		t.Fatal("an unreadable config was reported as no-saved-config")
	}
}

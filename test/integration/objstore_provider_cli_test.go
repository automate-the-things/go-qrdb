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

//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writeObjstoreProviderConfig writes a configuration with the given YAML body
// and returns its path.
func writeObjstoreProviderConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "qrdb.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

// requireEmptyDataDir fails unless dataDir is absent or empty.
func requireEmptyDataDir(t *testing.T, dataDir string) {
	t.Helper()
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		t.Fatalf("ReadDir(%s): %v", dataDir, err)
	}
	if len(entries) != 0 {
		t.Fatalf("the refused start left %d entries in %s", len(entries), dataDir)
	}
}

// TestObjstoreProviderCLI_RefusedAtLoad: the real qrdbd start exits non-zero
// on an archive tier, an unknown provider and a credential reference the
// provider does not read, in storage.objstore and in backup.destination; the
// output names the key and the data directory stays empty.
func TestObjstoreProviderCLI_RefusedAtLoad(t *testing.T) {
	bin := buildBinary(t)
	absent := filepath.Join(t.TempDir(), "absent-secret")
	sections := []struct {
		name    string
		section string
		key     string
	}{
		{"archive", "provider: glacier\n", ".provider"},
		{"unknown", "provider: nosuch\n", ".provider"},
		{"ignored_reference", "provider: local\nsettings:\n  path: " + filepath.Join(t.TempDir(), "repo") +
			"\ncredentials:\n  secret_file: " + absent + "\n", ".credentials.secret_file"},
	}
	indent := func(section, pad string) string {
		lines := strings.Split(strings.TrimSuffix(section, "\n"), "\n")
		for i, l := range lines {
			lines[i] = pad + l
		}
		return strings.Join(lines, "\n") + "\n"
	}
	for _, tc := range sections {
		for _, where := range []struct{ field, body string }{
			{"storage.objstore", "storage:\n  backend: \"objstore\"\n  objstore:\n" + indent(tc.section, "    ")},
			{"backup.destination", "backup:\n  destination:\n" + indent(tc.section, "    ")},
		} {
			t.Run(where.field+"/"+tc.name, func(t *testing.T) {
				dataDir := filepath.Join(t.TempDir(), "data")
				out := &watchOutputBuf{}
				cmd := spawnNode(t, bin, []string{
					"start",
					"--config", writeObjstoreProviderConfig(t, where.body),
					"--mode", "standalone",
					"--raft-data-dir", dataDir,
				}, out)
				if err := awaitNodeExit(t, cmd, 30*time.Second); err == nil {
					t.Fatalf("qrdbd start accepted %s:\n%s", tc.name, out)
				}
				if want := where.field + tc.key; !strings.Contains(out.String(), want) {
					t.Fatalf("output does not name %q:\n%s", want, out)
				}
				requireEmptyDataDir(t, dataDir)
			})
		}
	}
}

// TestObjstoreProviderCLI_RaftStorageStillRefused: a raft configuration
// naming objstore as the state machine storage keeps the raft.sm_storage
// refusal; the provider check does not replace it.
func TestObjstoreProviderCLI_RaftStorageStillRefused(t *testing.T) {
	bin := buildBinary(t)
	dataDir := filepath.Join(t.TempDir(), "data")
	out := &watchOutputBuf{}
	cmd := spawnNode(t, bin, []string{
		"start",
		"--config", writeObjstoreProviderConfig(t, "raft:\n  sm_storage: \"objstore\"\n"+
			"storage:\n  objstore:\n    provider: nosuch\n"),
		"--mode", "raft",
		"--raft-data-dir", dataDir,
	}, out)
	if err := awaitNodeExit(t, cmd, 30*time.Second); err == nil {
		t.Fatalf("qrdbd start accepted objstore as raft state storage:\n%s", out)
	}
	if !strings.Contains(out.String(), "raft.sm_storage") ||
		!strings.Contains(out.String(), "cannot back the state machine hot apply path") {
		t.Fatalf("output does not carry the raft.sm_storage refusal:\n%s", out)
	}
	if strings.Contains(out.String(), "storage.objstore.provider") {
		t.Fatalf("the provider check replaced the raft refusal:\n%s", out)
	}
	requireEmptyDataDir(t, dataDir)
}

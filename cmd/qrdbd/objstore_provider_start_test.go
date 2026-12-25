// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// writeObjstoreStartConfig writes a start configuration in mode, with the
// storage section storage (YAML under "storage:", may be empty) and the
// backup destination destination (YAML under "backup.destination:", may be
// empty), and returns its path and data directory.
func writeObjstoreStartConfig(t *testing.T, mode, storage, destination string) (string, string) {
	t.Helper()
	path := writeBindHostConfig(t, `  host: "127.0.0.1"
  admin_port: 19443`)
	body, err := os.ReadFile(path)
	require.NoError(t, err)
	text := strings.Replace(string(body), `mode: "raft"`, `mode: "`+mode+`"`, 1)
	if storage != "" {
		text += "storage:\n" + storage
	}
	if destination != "" {
		text += "backup:\n  destination:\n" + destination
	}
	require.NoError(t, os.WriteFile(path, []byte(text), 0o600))
	return path, filepath.Join(filepath.Dir(path), "data")
}

func resolveObjstoreStart(t *testing.T, path string) error {
	t.Helper()
	cmd, f := newStartCmdWithFlags()
	require.NoError(t, cmd.ParseFlags([]string{"--config", path}))
	return resolveStartFlags(cmd, f)
}

// TestStart_ObjstoreProviderRefusedAtLoad: an unknown provider, an archive
// tier and an ignored credential reference are refused while the
// configuration loads, before any listener or store, as a ValidationError
// naming the key, with the typed refusal under it: for backup.destination in
// both run modes, for storage.objstore on a standalone objstore node.
func TestStart_ObjstoreProviderRefusedAtLoad(t *testing.T) {
	absent := filepath.Join(t.TempDir(), "absent-secret")
	refusals := []struct {
		name    string
		section string
		key     string
		is      func(error) bool
	}{
		{"unknown", "provider: qrdb-no-such-provider\n", ".provider", func(err error) bool {
			var e *objstore.UnsupportedProviderError
			return errors.As(err, &e)
		}},
		{"archive", "provider: glacier\n", ".provider", func(err error) bool {
			var e *objstore.ArchiveTierUnsupportedError
			return errors.As(err, &e)
		}},
		{"ignored_reference", "provider: local\ncredentials:\n  secret_file: " + absent + "\n", ".credentials.secret_file", func(err error) bool {
			var e *objstore.CredentialIgnoredError
			return errors.As(err, &e)
		}},
	}
	indent := func(section, pad string) string {
		lines := strings.Split(strings.TrimSuffix(section, "\n"), "\n")
		for i, l := range lines {
			lines[i] = pad + l
		}
		return strings.Join(lines, "\n") + "\n"
	}
	for _, tc := range refusals {
		for _, mode := range []string{"raft", "standalone"} {
			t.Run("backup.destination/"+mode+"/"+tc.name, func(t *testing.T) {
				path, dataDir := writeObjstoreStartConfig(t, mode, "", indent(tc.section, "    "))
				err := resolveObjstoreStart(t, path)
				var ve *qrdbconfig.ValidationError
				require.True(t, errors.As(err, &ve), "resolveStartFlags = %v, want a ValidationError", err)
				assert.Equal(t, "backup.destination"+tc.key, ve.Field)
				assert.True(t, tc.is(err), "typed refusal not reachable: %v", err)
				assert.NoDirExists(t, dataDir)
			})
		}
		t.Run("storage.objstore/standalone/"+tc.name, func(t *testing.T) {
			path, dataDir := writeObjstoreStartConfig(t, "standalone",
				"  backend: objstore\n  objstore:\n"+indent(tc.section, "    "), "")
			err := resolveObjstoreStart(t, path)
			var ve *qrdbconfig.ValidationError
			require.True(t, errors.As(err, &ve), "resolveStartFlags = %v, want a ValidationError", err)
			assert.Equal(t, "storage.objstore"+tc.key, ve.Field)
			assert.True(t, tc.is(err), "typed refusal not reachable: %v", err)
			assert.NoDirExists(t, dataDir)
		})
	}
}

// TestStart_UnusedObjstoreSection: a pebble node with a storage.objstore
// section naming an unknown provider starts, since it never opens that
// section; the same section with an inline credential is refused as before.
func TestStart_UnusedObjstoreSection(t *testing.T) {
	path, _ := writeObjstoreStartConfig(t, "standalone",
		"  backend: pebble\n  objstore:\n    provider: qrdb-no-such-provider\n", "")
	require.NoError(t, resolveObjstoreStart(t, path))

	const value = "inline-objstore-credential-must-not-leak"
	path, _ = writeObjstoreStartConfig(t, "standalone",
		"  backend: pebble\n  objstore:\n    provider: qrdb-no-such-provider\n    settings:\n      secret_key: "+value+"\n", "")
	err := resolveObjstoreStart(t, path)
	var ve *qrdbconfig.ValidationError
	require.True(t, errors.As(err, &ve), "resolveStartFlags = %v, want a ValidationError", err)
	assert.Equal(t, "storage.objstore.settings", ve.Field)
	assert.NotContains(t, err.Error(), value)
}

// TestStart_ObjstoreNodeDefaultsToLocal: a standalone objstore node with no
// provider checks as local and passes the load check.
func TestStart_ObjstoreNodeDefaultsToLocal(t *testing.T) {
	path, _ := writeObjstoreStartConfig(t, "standalone", "  backend: objstore\n", "")
	require.NoError(t, resolveObjstoreStart(t, path))
}

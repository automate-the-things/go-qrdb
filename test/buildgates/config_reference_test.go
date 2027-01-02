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

package buildgates

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
)

const (
	configReferenceStart = "<!-- key table: start -->\n"
	configReferenceEnd   = "<!-- key table: end -->\n"
)

// The table of every configuration key in docs/12-configuration.md is the one
// the registry generates. QRDB_UPDATE_GOLDEN=1 writes it.
func TestConfigReferenceMatchesRegistry(t *testing.T) {
	path := filepath.Join(repoRoot(t), "docs", "12-configuration.md")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	before, rest, foundStart := strings.Cut(string(data), configReferenceStart)
	committed, after, foundEnd := strings.Cut(rest, configReferenceEnd)
	if !foundStart || !foundEnd {
		t.Fatalf("%s has no generated key table between %q and %q", path, configReferenceStart, configReferenceEnd)
	}
	want, err := config.ReferenceTable()
	if err != nil {
		t.Fatal(err)
	}
	if committed == want {
		return
	}
	if os.Getenv("QRDB_UPDATE_GOLDEN") != "" {
		updated := before + configReferenceStart + want + configReferenceEnd + after
		if err := os.WriteFile(path, []byte(updated), 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Errorf("the key table in docs/12-configuration.md is not the generated one; run\n" +
		"QRDB_UPDATE_GOLDEN=1 go test -run TestConfigReferenceMatchesRegistry ./test/buildgates\nand commit the result")
}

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

package objstoredb

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestNoObjstoreConfig_RefusedWithSentinel checks that Namespace refuses a
// configuration with no object storage with errNoObjstoreConfig.
func TestNoObjstoreConfig_RefusedWithSentinel(t *testing.T) {
	cfg := database.DatabaseConfig{Name: "blobs", Backend: database.BackendObjstore}
	if _, err := Namespace(cfg); !errors.Is(err, errNoObjstoreConfig) {
		t.Fatalf("Namespace with no objstore config = %v, want errNoObjstoreConfig", err)
	}
}

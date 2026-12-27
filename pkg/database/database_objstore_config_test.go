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

package database

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A database keeps its own objstore provider block: mutating the config it
// was created from, or the copy Config returns, does not redirect the
// namespace the live database reclaims and releases at drop.
func TestDatabase_ConfigKeepsItsOwnObjstoreBlock(t *testing.T) {
	cfg := DatabaseConfig{
		Name:    "blobs",
		Backend: BackendObjstore,
		Objstore: &DatabaseObjstoreConfig{
			Provider: "s3",
			Settings: map[string]string{"bucket": "original"},
		},
	}
	db := NewDatabase(cfg, nil, t.TempDir())

	cfg.Objstore.Provider = "gcs"
	cfg.Objstore.Settings["bucket"] = "redirected"
	got := db.Config()
	require.NotNil(t, got.Objstore)
	assert.Equal(t, "s3", got.Objstore.Provider, "the caller's config is not retained")
	assert.Equal(t, "original", got.Objstore.Settings["bucket"], "the caller's settings map is not retained")

	got.Objstore.Settings["bucket"] = "returned-copy"
	got.Objstore.KeyFile = "/elsewhere"
	again := db.Config()
	assert.Equal(t, "original", again.Objstore.Settings["bucket"], "Config returns a copy of the settings")
	assert.Empty(t, again.Objstore.KeyFile, "Config returns a copy of the provider block")

	assert.Nil(t, (*DatabaseObjstoreConfig)(nil).Clone())
}

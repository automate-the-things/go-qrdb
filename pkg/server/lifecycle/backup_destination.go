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

package lifecycle

import (
	"errors"
	"maps"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// errBackupDestinationProvider reports a backup.destination without a
// provider. A destination has no default: a backup kept under the node data
// directory would die with it.
var errBackupDestinationProvider = errors.New("provider is required")

// OpenBackupDestination opens the go-objstore provider a backup.destination
// block names, as the store a backupsink.Sink writes backup artifacts to and
// reads them back from. It is the one opener both composers (qrdbd and the
// embedded SDK node) use, so neither imports go-objstore itself.
//
// The local provider gets no default path, and its tree (data and journal) is
// created owner-only, a group- or world-accessible root refused. The caller
// owns the returned engine and closes it.
func OpenBackupDestination(cfg qrdbconfig.ObjstoreConfig) (*objstore.Engine, error) {
	if cfg.Provider == "" {
		return nil, &BackupDestinationError{Err: errBackupDestinationProvider}
	}
	settings := maps.Clone(cfg.Settings)
	if settings == nil {
		settings = map[string]string{}
	}
	engine, err := objstore.New(cfg.Provider, settings, objstoreCredentialOption(cfg), objstore.WithOwnerOnlyTree())
	if err != nil {
		return nil, &BackupDestinationError{Provider: cfg.Provider, Err: err}
	}
	return engine, nil
}

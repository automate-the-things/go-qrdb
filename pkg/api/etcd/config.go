//go:build qrdb_etcd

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

package etcd

import "github.com/jeremyhahn/go-qrdb/pkg/database"

// ValidateConfig checks that an EtcdConfig is valid for starting an
// etcd protocol server.
func ValidateConfig(cfg *database.EtcdConfig) error {
	if cfg == nil {
		return &InvalidRequestError{Detail: "etcd config is nil"}
	}
	return cfg.Validate()
}

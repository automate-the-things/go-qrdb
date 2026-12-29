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

//go:build !qrdb_vlog

package service

import "github.com/jeremyhahn/go-qrdb/pkg/vlog"

// NewLogService refuses in a build without qrdb_vlog: the named-log service
// is not compiled in, and the composer leaves it out.
func NewLogService(cfg LogServiceConfig) (LogService, error) {
	return nil, &vlog.NotCompiledError{}
}

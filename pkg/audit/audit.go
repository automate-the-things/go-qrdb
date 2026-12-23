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

package audit

import "context"

// Logger defines the audit logging interface.
type Logger interface {
	// Log records an audit entry to the configured backends.
	Log(ctx context.Context, entry *Entry) error

	// Close releases any resources held by the logger.
	Close() error
}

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

package capabilities

import "log/slog"

// WarnUnencryptedAtRest logs one WARNING per entry of c.UnencryptedAtRest.
// Composition roots call it once at boot with the profile they seal, so an
// operator who enabled seal learns at startup -- not from an audit -- that
// part of the node's data is stored unencrypted. It logs nothing when the
// profile reports no gap.
func (c Capabilities) WarnUnencryptedAtRest(logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	for _, gap := range c.UnencryptedAtRest {
		logger.Warn("seal is enabled but data is stored unencrypted at rest", slog.String("where", gap))
	}
}

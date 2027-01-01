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

package writemode

import (
	qcwritemode "github.com/jeremyhahn/go-quicraft/pkg/writemode"
)

// InvalidModeError is returned when a write mode string cannot be parsed
// or when a Mode value is outside the valid range.
type InvalidModeError = qcwritemode.InvalidModeError

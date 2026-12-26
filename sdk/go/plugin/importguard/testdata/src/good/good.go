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

// Package good is a plugin on the contract.
package good

import (
	_ "context"

	_ "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	_ "github.com/jeremyhahn/go-qrdb/sdk/go/plugin"
	_ "github.com/jeremyhahn/go-qrdb/sdk/go/proto/plugin/v1"
)

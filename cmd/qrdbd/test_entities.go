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

//go:build qrdb_bridgetest

package main

import (
	"github.com/jeremyhahn/go-qrdb/internal/bridgetest"
	"github.com/jeremyhahn/go-qrdb/pkg/entity"
)

// init registers the bridge_users test entity in the qrdbd the integration
// tests build with the qrdb_bridgetest tag. No release build sets the tag.
func init() {
	if err := entity.Global().Register(bridgetest.Registration()); err != nil {
		panic(err)
	}
}

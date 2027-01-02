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

//go:build !integration && !webui

package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestConsoleServerOptions_HeadlessAddsNone: the headless daemon passes the
// server no console option at all.
func TestConsoleServerOptions_HeadlessAddsNone(t *testing.T) {
	assert.Empty(t, consoleServerOptions(), "a build without webui must add no server option for a console")
}

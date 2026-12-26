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

// Command pluginimports refuses a plugin module that imports more of go-qrdb
// than the plugin contract. A plugin's CI runs it with the plugin's build tags:
//
//	go get -tool github.com/jeremyhahn/go-qrdb/sdk/go/plugin/importguard/cmd/pluginimports
//	GOFLAGS=-tags=plugin_invoices go tool pluginimports ./...
//
// It exits with a status other than 0 when it finds such an import. The tags go
// in GOFLAGS: the flag -tags of the command has no effect.
package main

import (
	"golang.org/x/tools/go/analysis/singlechecker"

	"github.com/jeremyhahn/go-qrdb/sdk/go/plugin/importguard"
)

// checker is a variable because singlechecker.Main always ends the process.
var checker = singlechecker.Main

func main() { checker(importguard.Analyzer) }

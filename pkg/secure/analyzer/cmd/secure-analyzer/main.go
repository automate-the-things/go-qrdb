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

// Command secure-analyzer is a standalone go vet tool that runs the two
// pkg/secure analyzers: securecheck (declaration and access rules 1-4) and
// securecopy (lifetimes of copies taken out of protected memory). Build it and
// use it via:
//
//	go build -o $(go env GOPATH)/bin/secure-analyzer \
//	    ./pkg/secure/analyzer/cmd/secure-analyzer
//	go vet -vettool=$(go env GOPATH)/bin/secure-analyzer ./...
package main

import (
	"golang.org/x/tools/go/analysis/multichecker"

	"github.com/jeremyhahn/go-qrdb/pkg/secure/analyzer"
)

func main() {
	multichecker.Main(analyzer.Analyzer, analyzer.CopyOutAnalyzer)
}

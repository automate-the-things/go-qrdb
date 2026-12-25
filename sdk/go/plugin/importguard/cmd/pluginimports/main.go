// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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

func main() { singlechecker.Main(importguard.Analyzer) }

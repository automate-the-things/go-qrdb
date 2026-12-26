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

// Package importguard is the analyzer that keeps a Go plugin on the plugin
// contract. A plugin that imports another package of go-qrdb reaches the
// platform without its own principal and grant when it is compiled in, and no
// longer runs sandboxed from the same source, so every such import is refused.
//
// The command cmd/pluginimports runs it over a plugin's module.
package importguard

import (
	"fmt"
	"go/ast"
	"go/parser"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
)

const (
	module = "github.com/jeremyhahn/go-qrdb"
	sdk    = module + "/sdk/go/plugin"
)

// protoRoots hold only generated protos: the contract with the permission
// option, and the platform's public API.
var protoRoots = []string{
	module + "/sdk/go/proto/",
	module + "/pkg/api/grpc/proto/",
}

// Analyzer reports each import of go-qrdb that is neither sdk/go/plugin nor a
// generated proto. Test files, and files the current build tags leave out, are
// held to the same rule. Imports of the plugin's dependencies are not followed.
var Analyzer = &analysis.Analyzer{
	Name: "pluginimports",
	Doc:  "report imports of go-qrdb other than sdk/go/plugin and the generated protos",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		check(pass, file)
	}
	for _, name := range pass.IgnoredFiles {
		// No build tag makes the go command read a file named _x.go or .x.go.
		if base := filepath.Base(name); filepath.Ext(base) != ".go" || base[0] == '_' || base[0] == '.' {
			continue
		}
		src, err := pass.ReadFile(name)
		if err != nil {
			return nil, fmt.Errorf("read a file the build tags leave out: %w", err)
		}
		file, err := parser.ParseFile(pass.Fset, name, src, parser.ImportsOnly)
		if err != nil {
			return nil, fmt.Errorf("parse a file the build tags leave out: %w", err)
		}
		check(pass, file)
	}
	return nil, nil
}

func check(pass *analysis.Pass, file *ast.File) {
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil || allowed(path) {
			continue // the parser has refused a path that is no string
		}
		pass.Reportf(spec.Path.Pos(), "a plugin may not import %s: of go-qrdb it imports only %s and the generated protos", path, sdk)
	}
}

func allowed(path string) bool {
	if path != module && !strings.HasPrefix(path, module+"/") {
		return true
	}
	if path == sdk {
		return true
	}
	for _, root := range protoRoots {
		if strings.HasPrefix(path, root) {
			return true
		}
	}
	return false
}

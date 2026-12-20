// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"github.com/jeremyhahn/go-qrdb/internal/builtinmethod"
	"github.com/jeremyhahn/go-qrdb/internal/builtinrule"
)

// The server installs the built-in method rule classification
// (internal/builtinmethod) for every check that refuses such a rule outside
// pkg/server and pkg/api/mcp: the node's sealed-window listener
// (sdk/go/node), which links this package. The classification reads the
// built-in protobuf descriptor and the public-verb table, which live beneath
// pkg/api; installing it from here keeps them out of a lean standalone
// embedder's import graph (#2632).
func init() {
	builtinrule.Refusal = builtinmethod.RuleRefusal
}

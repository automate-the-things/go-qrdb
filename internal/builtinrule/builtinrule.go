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

// Package builtinrule carries the classification of a method rate-limit rule
// on a built-in operation to every check that refuses one: the multi-protocol
// server's start (pkg/server) and the node's sealed-window listener
// (sdk/go/node). Both refuse such a rule with the same
// *ratelimit.BuiltinMethodRuleError, naming the permission or service
// throttle that applies instead (plan 2357, #2632), without making the
// classification part of either package's public API.
//
// The classification itself lives in internal/builtinmethod, which pkg/server
// installs from its init (pkg/api/mcp calls it directly): it reads the built-in protobuf descriptor and the public-verb table
// beneath pkg/api, which a lean standalone embedder must not import
// (test/buildgates TestLeanStandaloneImportGraph). sdk/go/node links
// pkg/server, so the classification is installed before any node code runs.
package builtinrule

// Refusal returns the refusal of a method rule on method when method is a
// method of a built-in service descriptor (*ratelimit.BuiltinMethodRuleError),
// and nil otherwise. pkg/server sets it from its init; it is never nil in a
// program that links pkg/server.
var Refusal func(method string) error

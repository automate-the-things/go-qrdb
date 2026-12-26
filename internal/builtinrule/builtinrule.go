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

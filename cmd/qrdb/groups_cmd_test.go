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

package main

import "testing"

// The groups commands' argument validation runs before any client call; the
// server round trips are covered by test/integration/api/cli_groups_test.go
// on every protocol.
func TestGroupsCmd_ArgumentValidation(t *testing.T) {
	cases := map[string][]string{
		"create without --name":       {"groups", "create"},
		"get without id":              {"groups", "get"},
		"get-by-name without name":    {"groups", "get-by-name"},
		"update without id":           {"groups", "update"},
		"delete without id":           {"groups", "delete"},
		"add-member without --group":  {"groups", "add-member", "--user", "1"},
		"add-member without --user":   {"groups", "add-member", "--group", "g1"},
		"remove-member without flags": {"groups", "remove-member"},
		"members without group id":    {"groups", "members"},
		"list with a positional":      {"groups", "list", "extra"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := executeCommand(newTestRootCmdAuth(), args...); err == nil {
				t.Fatalf("%v: expected an error", args)
			}
		})
	}
}

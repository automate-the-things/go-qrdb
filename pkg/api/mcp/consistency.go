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

package mcp

import (
	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// readOptsFromArg parses the optional "consistency" string arg from a tool
// request. An absent or empty string returns (zero, false, nil), meaning the
// caller should use the plain (default) service method. A non-empty but
// unrecognised value returns a non-nil error. A recognised value returns the
// corresponding ReadOptions with AllowStale set when the level is Eventual.
func readOptsFromArg(req mcp.CallToolRequest) (consistency.ReadOptions, bool, error) {
	s := mcp.ParseString(req, "consistency", "")
	if s == "" {
		return consistency.ReadOptions{}, false, nil
	}
	level, err := consistency.ParseLevel(s)
	if err != nil {
		return consistency.ReadOptions{}, false, err
	}
	return consistency.ReadOptions{
		Consistency: level,
		AllowStale:  level == consistency.Eventual,
	}, true, nil
}

// writeModeFromArg parses the optional "write_mode" string arg from a tool
// request. An absent or empty string returns (zero, false, nil), meaning the
// caller should use the plain (default) service method. A non-empty but
// unrecognised value returns a non-nil error.
func writeModeFromArg(req mcp.CallToolRequest) (writemode.Mode, bool, error) {
	s := mcp.ParseString(req, "write_mode", "")
	if s == "" {
		return writemode.Sync, false, nil
	}
	mode, err := writemode.FromString(s)
	if err != nil {
		return writemode.Sync, false, err
	}
	return mode, true, nil
}

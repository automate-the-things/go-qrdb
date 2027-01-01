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

import (
	"fmt"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// printClusterMigration appends a barrier's cluster-wide encryption migration
// to a status table: one summary line, then one line per owner in rolling
// order -- its step, and its own report for the migration's generation.
func printClusterMigration(m *transport.ClusterMigration) {
	const label = "Migration:       "
	switch {
	case m == nil:
		_, _ = fmt.Fprintf(outputWriter, "%snone in progress\n", label)
		return
	case m.Unconfirmed:
		_, _ = fmt.Fprintf(outputWriter, "%sunconfirmed (the replicated record could not be read)\n", label)
		return
	}
	_, _ = fmt.Fprintf(outputWriter, "%sto %s, generation %d, %d of %d owners done\n", label, m.Target, m.Generation, m.Acked, m.Total)
	for _, n := range m.Nodes {
		step := n.Step
		if step == "" {
			step = "-"
		}
		phase := n.Phase
		if phase == "" {
			phase = "not reported"
		}
		if n.Attempts > 0 {
			phase = fmt.Sprintf("%s, attempt %d", phase, n.Attempts)
		}
		if n.Detail != "" {
			phase = fmt.Sprintf("%s: %s", phase, n.Detail)
		}
		_, _ = fmt.Fprintf(outputWriter, "  %-14s %-10s %s\n", n.NodeID, step, phase)
	}
}

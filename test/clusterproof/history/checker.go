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

//go:build clusterproof

package history

// Checker judges a history. The acknowledged-write ledger is one; a
// linearizability checker plugs in beside it through the same interface.
//
// Check returns an error only when it could not judge -- a history it cannot
// interpret -- and never for a history it judged and found wanting: that is a
// Result with Valid false and the anomalies that make it so.
type Checker interface {
	Check(h History) (Result, error)
}

// Result is one checker's verdict on one history.
type Result struct {
	// Checker names the checker that produced the verdict.
	Checker string `json:"checker"`
	// Valid is true only when the checker examined the history and found
	// no anomaly. A checker that had nothing to examine is not valid.
	Valid bool `json:"valid"`
	// Checked is how many operations the verdict rests on, in the
	// checker's own unit, so an evidence bundle shows what was proven.
	Checked int `json:"checked"`
	// Anomalies are the findings, each naming the operations behind it.
	Anomalies []Anomaly `json:"anomalies,omitempty"`
}

// Anomaly is one finding. Kind is the checker's own vocabulary; OpIDs are the
// operations a reader must look at to see it.
type Anomaly struct {
	Kind   string   `json:"kind"`
	Key    string   `json:"key,omitempty"`
	Value  string   `json:"value,omitempty"`
	OpIDs  []uint64 `json:"op_ids,omitempty"`
	Detail string   `json:"detail"`
}

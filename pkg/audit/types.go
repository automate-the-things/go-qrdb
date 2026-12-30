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

// Package audit provides the compliance audit trail: an AuditLogger sink
// interface, the sinks that implement it, and the emit helpers that decide
// what happens when a sink refuses.
//
// There is no configuration struct and no factory. A caller composes the
// sinks it wants and holds the result; NewAggregateLogger fans one Emit out
// to several. The node composes a ChainFileLogger over an append-only
// hash-chained NDJSON file, a RingBuffer for recent history, and a SlogSink
// for the operator's log.
//
// Query is served by whichever composed sink can answer it: ChainFileLogger
// scans its file, RingBuffer serves from memory, and the sinks that keep
// nothing (NoopLogger, SlogSink) report Total: -1 to say "not answerable
// here" rather than "no results". An aggregate returns the first non-empty
// page from its children.
//
// This comment previously described "configurable dual-backend audit logging
// with support for internal KVStore database and/or filesystem JSON log
// output". There has never been a KVStore backend, an `__sys:audit/` key
// space, or anything configurable about which backend is used (go-qrdb#446).
package audit

import "time"

const (
	// ResultSuccess indicates the audited action completed successfully.
	ResultSuccess = "success"

	// ResultDenied indicates the audited action was denied.
	ResultDenied = "denied"
)

// Entry represents a single audit log event.
type Entry struct {
	Timestamp time.Time         `json:"timestamp"`
	TenantID  string            `json:"tenantID"`
	Subject   string            `json:"subject"`
	Action    string            `json:"action"`
	Resource  string            `json:"resource"`
	Result    string            `json:"result"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

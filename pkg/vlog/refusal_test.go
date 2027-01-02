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

package vlog

import (
	"reflect"
	"testing"
)

func TestRefusalMetadata_RoundTrips(t *testing.T) {
	id := LogID{TenantID: "acme", Database: "ledger", Log: "certs"}
	cases := map[string]struct {
		err     interface{ Metadata() map[string]string }
		rebuild func(map[string]string) error
	}{
		"log exists":         {&LogExistsError{ID: id}, func(md map[string]string) error { return LogExistsFromMetadata(md) }},
		"checkpoint exists":  {&CheckpointExistsError{Size: 1<<64 - 1}, func(md map[string]string) error { return CheckpointExistsFromMetadata(md) }},
		"stale checkpoint":   {&StaleCheckpointError{Size: 1<<64 - 1}, func(md map[string]string) error { return StaleCheckpointFromMetadata(md) }},
		"expire not allowed": {&ExpireNotAllowedError{ID: id}, func(md map[string]string) error { return ExpireNotAllowedFromMetadata(md) }},
	}
	for name, c := range cases {
		if got := c.rebuild(c.err.Metadata()); !reflect.DeepEqual(got, c.err) {
			t.Errorf("%s: rebuilt %#v, want %#v", name, got, c.err)
		}
	}
}

// TestRefusalMetadata_MissingKeysKeepTheType checks the reason, not the
// metadata, carries the refusal: metadata that lost its keys or carries a
// malformed size still rebuilds the typed error, with zero fields.
func TestRefusalMetadata_MissingKeysKeepTheType(t *testing.T) {
	for _, md := range []map[string]string{nil, {refusalKeySize: "not-a-number"}, {refusalKeySize: "-1"}} {
		if got := CheckpointExistsFromMetadata(md); got.Size != 0 {
			t.Errorf("CheckpointExistsFromMetadata(%v) = %+v, want size 0", md, got)
		}
		if got := StaleCheckpointFromMetadata(md); got.Size != 0 {
			t.Errorf("StaleCheckpointFromMetadata(%v) = %+v, want size 0", md, got)
		}
		if got := LogExistsFromMetadata(md); got.ID != (LogID{}) {
			t.Errorf("LogExistsFromMetadata(%v) = %+v, want the zero LogID", md, got)
		}
		if got := ExpireNotAllowedFromMetadata(md); got.ID != (LogID{}) {
			t.Errorf("ExpireNotAllowedFromMetadata(%v) = %+v, want the zero LogID", md, got)
		}
	}
}

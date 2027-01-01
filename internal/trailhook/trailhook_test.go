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

package trailhook

import (
	"errors"
	"os"
	"testing"
)

// fakeTrail is a Trail without files.
type fakeTrail struct{}

func (*fakeTrail) Read() ([]byte, error) { return nil, nil }
func (*fakeTrail) Close() error          { return nil }

// TestSnapshot_NotRegistered checks that a snapshot asked for before any
// function is registered is refused by name.
func TestSnapshot_NotRegistered(t *testing.T) {
	trail, err := Snapshot("audit.ndjson")
	if trail != nil || !errors.Is(err, ErrNotRegistered) {
		t.Errorf("Snapshot = %v, %v; want ErrNotRegistered", trail, err)
	}
}

// TestSnapshot_CallsTheRegisteredFunction checks that the registered function
// gets the path and that its answer comes back unchanged.
func TestSnapshot_CallsTheRegisteredFunction(t *testing.T) {
	t.Cleanup(func() { Register(nil) })
	tests := []struct {
		name  string
		trail Trail
		err   error
	}{
		{name: "a trail", trail: &fakeTrail{}},
		{name: "nothing written"},
		{name: "an error", err: os.ErrPermission},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got string
			Register(func(path string) (Trail, error) {
				got = path
				return tt.trail, tt.err
			})
			trail, err := Snapshot("audit.ndjson")
			if trail != tt.trail || !errors.Is(err, tt.err) {
				t.Errorf("Snapshot = %v, %v; want %v, %v", trail, err, tt.trail, tt.err)
			}
			if got != "audit.ndjson" {
				t.Errorf("the function got path %q, want audit.ndjson", got)
			}
		})
	}
}
